"""
kraken_futures.py — connecteur Kraken Futures (perpétuels USD, ex. PF_XBTUSD) pour breakout_bot.py.

API : https://futures.kraken.com/derivatives/api/v3/...  (bougies : /api/charts/v1/...)
Authentification (doc Kraken) : Authent = base64( HMAC-SHA512( base64decode(secret),
                                         SHA256(postData + nonce + endpointPath) ) )
avec endpointPath = "/api/v3/<endpoint>" (sans le préfixe /derivatives).

Sécurité :
- levier x1 : la valeur des positions ne dépasse jamais la marge disponible ; préférence de levier max 1
  (marge isolée) demandée à Kraken pour chaque contrat au démarrage ;
- tous les ordres de sortie sont reduceOnly : ils ne peuvent que réduire une position, jamais en ouvrir une ;
- le stop est déplacé avec editorder (pas d'instant sans stop), repli annulation + repose si refusé.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import time
import urllib.error
import urllib.parse
import urllib.request

log = logging.getLogger("breakout")

BASE = "https://futures.kraken.com"
TF_NAMES = {60: "1h", 240: "4h", 1440: "1d"}
# paires spot du bot -> contrats perpétuels
SPOT_TO_PERP = {"XBTUSDC": "PF_XBTUSD", "XBTUSD": "PF_XBTUSD", "SOLUSDC": "PF_SOLUSD", "SOLUSD": "PF_SOLUSD",
                "XRPUSDC": "PF_XRPUSD", "XRPUSD": "PF_XRPUSD", "ETHUSDC": "PF_ETHUSD", "ETHUSD": "PF_ETHUSD"}


class FuturesError(Exception):
    pass


class KrakenFutures:
    def __init__(self, key="", secret="", base=BASE, timeout=20, ssl_ctx=None):
        self.key, self.secret, self.base, self.timeout, self.ssl_ctx = key, secret, base.rstrip("/"), timeout, ssl_ctx
        self._instr = None
        self._strip_prefix = True   # endpointPath sans "/derivatives" (doc) ; bascule auto si la clé est refusée

    # ---------------------------------------------------------------- transport
    def _http(self, method, url, body=None, headers=None):
        req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
        req.add_header("User-Agent", "breakout-bot/1.0")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=self.ssl_ctx) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            try:
                return json.loads(e.read().decode())
            except Exception:
                raise FuturesError(f"HTTP {e.code} sur {url}")

    def public(self, endpoint, **params):
        url = f"{self.base}/derivatives/api/v3/{endpoint}"
        if params:
            url += "?" + urllib.parse.urlencode(params)
        for attempt in range(3):
            try:
                res = self._http("GET", url)
                break
            except (urllib.error.URLError, TimeoutError) as e:
                if attempt == 2:
                    raise
                log.warning("futures %s : %s — nouvel essai", endpoint, e)
                time.sleep(3 * (attempt + 1))
        if res.get("result") == "error":
            raise FuturesError(res.get("error", res))
        return res

    def _sign(self, post_data, path):
        sha = hashlib.sha256((post_data + path).encode()).digest()
        mac = hmac.new(base64.b64decode(self.secret), sha, hashlib.sha512)
        return base64.b64encode(mac.digest()).decode()

    def private(self, method, endpoint, **params):
        if not (self.key and self.secret):
            raise FuturesError("clés API futures absentes (KRAKEN_FUT_KEY / KRAKEN_FUT_SECRET)")
        post_data = urllib.parse.urlencode(params)
        for attempt in range(2):
            path = f"/api/v3/{endpoint}" if self._strip_prefix else f"/derivatives/api/v3/{endpoint}"
            headers = {"APIKey": self.key, "Authent": self._sign(post_data, path)}
            url = f"{self.base}/derivatives/api/v3/{endpoint}"
            if method == "GET":
                res = self._http("GET", url + ("?" + post_data if post_data else ""), headers=headers)
            else:
                headers["Content-Type"] = "application/x-www-form-urlencoded"
                res = self._http(method, url, body=post_data.encode(), headers=headers)
            err = str(res.get("error", ""))
            if res.get("result") == "error" and "authent" in err.lower() and attempt == 0:
                self._strip_prefix = not self._strip_prefix   # l'autre variante documentée
                continue
            break
        if res.get("result") == "error":
            raise FuturesError(err or res)
        return res

    # ---------------------------------------------------------------- marché
    def instruments(self):
        if self._instr is None:
            res = self.public("instruments")
            self._instr = {i["symbol"].upper(): i for i in res.get("instruments", [])}
        return self._instr

    def pair_info(self, symbol):
        i = self.instruments().get(symbol.upper())
        if not i:
            raise FuturesError(f"contrat inconnu : {symbol}")
        size_dec = int(i.get("contractValueTradePrecision", 4))
        tick = float(i.get("tickSize", 0.1))
        px_dec = max(0, -int(math.floor(math.log10(tick)))) if tick < 1 else 0
        step = 10 ** (-size_dec)
        return dict(key=symbol.upper(), base=symbol.upper(), quote="USD", ordermin=step, costmin=0.0,
                    lot_dec=max(size_dec, 0), px_dec=px_dec, tick=tick, raw=i)

    def ticker(self, symbol):
        for t in self.public("tickers").get("tickers", []):
            if t.get("symbol", "").upper() == symbol.upper():
                return t
        raise FuturesError(f"pas de ticker pour {symbol}")

    def candles(self, symbol, tf_min, n=720):
        res_name = TF_NAMES[tf_min]
        now = int(time.time())
        frm = now - n * tf_min * 60
        url = f"{self.base}/api/charts/v1/trade/{symbol.upper()}/{res_name}?from={frm}&to={now}"
        res = self._http("GET", url)
        out = []
        for c in res.get("candles", []):
            t = int(c["time"]) // 1000
            if t + tf_min * 60 <= now:   # bougies clôturées seulement
                out.append((t, float(c["open"]), float(c["high"]), float(c["low"]), float(c["close"])))
        out.sort()
        return out

    # ---------------------------------------------------------------- compte
    def accounts(self):
        return self.private("GET", "accounts").get("accounts", {})

    def available_margin(self):
        acc = self.accounts()
        flex = acc.get("flex") or {}
        for k in ("availableMargin", "portfolioValue", "balanceValue"):
            if k in flex:
                return float(flex[k])
        raise FuturesError(f"marge disponible introuvable dans /accounts : {list(acc)}")

    def portfolio_value(self):
        flex = self.accounts().get("flex") or {}
        return float(flex.get("portfolioValue", flex.get("balanceValue", 0.0)))

    def positions(self):
        return {p["symbol"].upper(): p for p in self.private("GET", "openpositions").get("openPositions", [])}

    def open_orders(self):
        return self.private("GET", "openorders").get("openOrders", [])

    def set_max_leverage(self, symbol, lev=1):
        """Marge isolée avec levier max `lev` (préférence Kraken par contrat)."""
        try:
            self.private("PUT", "leveragepreferences", symbol=symbol.upper(), maxLeverage=lev)
            return True
        except FuturesError as e:
            log.warning("  préférence de levier x%s non appliquée sur %s : %s", lev, symbol, e)
            return False

    def set_max_leverage_1(self, symbol):
        return self.set_max_leverage(symbol, 1)

    def last_fill(self, symbol, side):
        fills = self.private("GET", "fills").get("fills", [])
        fills = [f for f in fills if f.get("symbol", "").upper() == symbol.upper() and f.get("side") == side]
        return fills[0] if fills else None

    # ---------------------------------------------------------------- ordres
    def send(self, **p):
        res = self.private("POST", "sendorder", **p)
        st = res.get("sendStatus", {})
        if st.get("status") not in ("placed", "filled", "partiallyFilled", "untouched"):
            raise FuturesError(f"ordre refusé : {st.get('status')} {st}")
        return st

    def edit_stop(self, order_id, stop_price):
        res = self.private("POST", "editorder", orderId=order_id, stopPrice=stop_price)
        st = res.get("editStatus", {})
        if st.get("status") not in ("edited",):
            raise FuturesError(f"modification refusée : {st}")
        return st

    def cancel(self, order_id):
        return self.private("POST", "cancelorder", order_id=order_id)


# ===================================================================== broker pour Bot
class FuturesMarket:
    """Données de marché au format attendu par Bot (closed_candles / pair_info)."""
    def __init__(self, fut: KrakenFutures, tf_min):
        self.fut, self.tf = fut, tf_min

    def closed_candles(self, symbol):
        return self.fut.candles(symbol, self.tf)

    def pair_info(self, symbol):
        return self.fut.pair_info(symbol)


class FuturesBroker:
    """Long uniquement, marge isolée, levier cfg.leverage (défaut x1), stop reduceOnly chez Kraken."""
    live = True

    def __init__(self, cfg, fut: KrakenFutures, validate=False):
        self.cfg, self.fut, self.validate = cfg, fut, validate
        self.lev = max(1, min(int(getattr(cfg, "leverage", 1)), 5))   # garde-fou : jamais plus de x5
        self._lev_done = set()

    def _fmt(self, info, x, kind):
        return f"{x:.{info['lot_dec'] if kind == 'size' else info['px_dec']}f}"

    def _round_px(self, info, px):
        t = info["tick"]
        return round(math.floor(px / t) * t, info["px_dec"])

    def cash(self):
        return self.fut.available_margin()

    def equity(self, positions, prices):
        return self.fut.portfolio_value() or self.fut.available_margin()

    def buy(self, pair, vol, px):
        info = self.fut.pair_info(pair)
        if pair not in self._lev_done:
            self.fut.set_max_leverage(pair, int(self.lev))
            self._lev_done.add(pair)
        # jamais plus que marge disponible × levier (moins 3 % pour frais et écart de prix)
        cap = 0.97 * self.fut.available_margin() * self.lev / px
        q = 10 ** info["lot_dec"]
        vol = math.floor(min(vol, cap) * q) / q
        if vol < info["ordermin"]:
            raise FuturesError(f"taille {vol} sous le minimum {info['ordermin']} (marge insuffisante ?)")
        if self.validate:
            log.info("  [validate] achat mkt %s %s non envoyé", pair, self._fmt(info, vol, "size"))
            return dict(vol=vol, price=px, fee=0.0, validated=True)
        st = self.fut.send(orderType="mkt", symbol=pair, side="buy", size=self._fmt(info, vol, "size"))
        log.info("  ordre futures %s : %s", st.get("order_id"), st.get("status"))
        for _ in range(10):
            pos = self.fut.positions().get(pair.upper())
            if pos and pos.get("side") == "long":
                return dict(vol=float(pos["size"]), price=float(pos["price"]), fee=float(pos["size"]) * float(pos["price"]) * 0.0005)
            time.sleep(1)
        raise FuturesError("position introuvable après l'achat")

    def place_stop(self, pair, vol, price):
        info = self.fut.pair_info(pair)
        p = dict(orderType="stp", symbol=pair, side="sell", size=self._fmt(info, vol, "size"),
                 stopPrice=self._fmt(info, self._round_px(info, price), "px"), reduceOnly="true", triggerSignal="last")
        if self.validate:
            log.info("  [validate] stop %s", p)
            return None
        st = self.fut.send(**p)
        return st.get("order_id")

    def move_stop(self, pair, pos, price):
        info = self.fut.pair_info(pair)
        sp = self._fmt(info, self._round_px(info, price), "px")
        if self.validate or not pos.get("stop_txid"):
            return None
        try:
            self.fut.edit_stop(pos["stop_txid"], sp)
            return pos["stop_txid"]
        except FuturesError as e:
            log.warning("  editorder refusé (%s) — annulation + repose", e)
            if not self.fut.positions().get(pair.upper()):
                return "FILLED"
            try:
                self.fut.cancel(pos["stop_txid"])
            except FuturesError:
                pass
            return self.place_stop(pair, pos["vol"], price)

    def check_stop(self, pair, pos, candle):
        if self.validate:
            return pos["stop"] if candle[3] <= pos["stop"] else None
        if self.fut.positions().get(pair.upper()):
            ids = {o.get("order_id") for o in self.fut.open_orders()}
            if pos.get("stop_txid") not in ids:
                log.error("  %s : stop absent chez Kraken — repose immédiate", pair)
                pos["stop_txid"] = self.place_stop(pair, pos["vol"], pos["stop"])
            return None
        f = self.fut.last_fill(pair, "sell")
        return float(f["price"]) if f else pos["stop"]

    def close(self, pair, pos, px):
        return pos["vol"] * px * 0.0005

    def emergency_sell(self, pair, pos):
        info = self.fut.pair_info(pair)
        return self.fut.send(orderType="mkt", symbol=pair, side="sell", size=self._fmt(info, pos["vol"], "size"),
                             reduceOnly="true").get("order_id")
