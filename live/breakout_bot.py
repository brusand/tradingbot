#!/usr/bin/env python3
"""
breakout_bot.py — Bot breakout Donchian 4h, long-only, Kraken spot.

Stratégie (identique au backtest) :
  - entrée  : clôture 4h > plus haut des N bougies précédentes (N=55)
  - stop    : prix d'entrée - K x ATR20 (K=2), puis suiveur = max(stop, plus bas des X dernières bougies) (X=10)
  - sortie  : touche du stop (en live : ordre stop-loss posé chez Kraken, remonté à chaque bougie)
  - taille  : risque fixe (1 % du capital par défaut) / distance au stop

Modes :
  paper : données publiques Kraken, exécutions simulées (frais + slippage), aucune clé requise
  live  : ordres réels sur Kraken spot (clés API dans l'environnement ou ../.env)

Dépendances : Python 3.9+, bibliothèque standard uniquement.

Exemples :
  python3 breakout_bot.py --mode paper                     # boucle, paires XBTUSDC + SOLUSDC + XRPUSDC
  python3 breakout_bot.py --mode paper --once              # un seul cycle (cron/launchd)
  python3 breakout_bot.py --mode live --validate --once    # live, ordres seulement validés par Kraken
  python3 breakout_bot.py --mode live                      # live réel
  python3 breakout_bot.py --mode paper --status            # état courant
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import hmac
import json
import logging
import math
import logging.handlers
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Optional

HERE = Path(__file__).resolve().parent
API_URL = "https://api.kraken.com"
TF_MIN = 240
TF_SEC = TF_MIN * 60
log = logging.getLogger("breakout")


# ----------------------------------------------------------------------------- config
@dataclass
class Config:
    pairs: list = field(default_factory=lambda: ["XBTUSDC", "SOLUSDC", "XRPUSDC"])
    n_entry: int = 55          # canal d'entrée
    x_exit: int = 10           # canal de sortie
    k_atr: float = 2.0         # stop initial en ATR
    atr_len: int = 20
    risk: float = 0.01         # risque par trade (fraction du capital)
    max_risk_min_order: float = 0.03  # risque max accepté si on doit monter au minimum d'ordre Kraken
    max_alloc: float = 0.5     # part max du capital engagée par position
    fee: float = 0.008         # frais taker par côté (paper) — palier de base constaté sur le compte (--fees)
    fee_maker: float = 0.004   # frais maker (ordre limite qui attend dans le carnet)
    limit_entry: bool = True   # achat par ordre limite post-only (maker), repli au marché si non exécuté
    limit_wait_s: int = 900    # durée max de la tentative en limite avant le repli au marché
    slippage: float = 0.0005   # slippage par côté (paper)
    capital: float = 30.0      # capital initial (paper)
    delay_s: int = 120          # attente après la clôture 4h avant de lire la bougie
    leverage: int = 1           # futures : levier max (marge isolée) — taille plafonnée à capital × levier
    trend_ema: int = 0          # filtre de tendance : n'acheter que si clôture > EMA(trend_ema) (0 = aucun)
    futures: bool = False       # paper futures : seule la marge (notionnel / levier) est immobilisée


# ----------------------------------------------------------------------------- indicateurs
def ema(c, n):
    """EMA amorcée par la moyenne simple des n premières clôtures (None si pas assez de bougies)."""
    if len(c) < n:
        return None
    e = sum(c[:n]) / n
    a = 2 / (n + 1)
    for x in c[n:]:
        e = a * x + (1 - a) * e
    return e


def atr_wilder(h, l, c, n):
    tr = [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, len(c))]
    out = [0.0] * len(tr)
    if len(tr) < n:
        return out
    out[n - 1] = sum(tr[:n]) / n
    for i in range(n, len(tr)):
        out[i] = (out[i - 1] * (n - 1) + tr[i]) / n
    return out


# ----------------------------------------------------------------------------- Kraken REST
class KrakenError(Exception):
    pass


def ssl_context():
    """Certificats : certifi s'il est installé (Python python.org sur macOS n'a pas de magasin par défaut)."""
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except ImportError:
        return ssl.create_default_context()


SSL_CTX = ssl_context()


class Kraken:
    def __init__(self, key: str = "", secret: str = "", timeout: int = 20):
        self.key, self.secret, self.timeout = key, secret, timeout
        self._pairs = {}

    def _call(self, url, data=None, headers=None):
        req = urllib.request.Request(url, data=data, headers=headers or {})
        req.add_header("User-Agent", "breakout-bot/1.0")
        with urllib.request.urlopen(req, timeout=self.timeout, context=SSL_CTX) as r:
            res = json.loads(r.read().decode())
        if res.get("error"):
            raise KrakenError(", ".join(res["error"]))
        return res["result"]

    def public(self, method, retries=3, **params):
        url = f"{API_URL}/0/public/{method}"
        if params:
            url += "?" + urllib.parse.urlencode(params)
        for attempt in range(retries):
            try:
                return self._call(url)
            except (urllib.error.URLError, TimeoutError, KrakenError) as e:
                if attempt == retries - 1:
                    raise
                log.warning("API publique %s: %s — nouvel essai", method, e)
                time.sleep(3 * (attempt + 1))

    def private(self, method, **params):
        if not (self.key and self.secret):
            raise KrakenError("clés API absentes (KRAKEN_API_KEY / KRAKEN_API_SECRET)")
        path = f"/0/private/{method}"
        # nonce en nanosecondes : toujours supérieur à un nonce ms/µs déjà utilisé avec cette clé par un autre outil
        self._nonce = max(time.time_ns(), getattr(self, "_nonce", 0) + 1)
        params["nonce"] = str(self._nonce)
        body = urllib.parse.urlencode(params)
        sha = hashlib.sha256((params["nonce"] + body).encode()).digest()
        sig = hmac.new(base64.b64decode(self.secret), path.encode() + sha, hashlib.sha512)
        headers = {"API-Key": self.key, "API-Sign": base64.b64encode(sig.digest()).decode(),
                   "Content-Type": "application/x-www-form-urlencoded; charset=utf-8"}
        return self._call(API_URL + path, body.encode(), headers)

    def query_order(self, txid, tries=20):
        """Statut d'un ordre. Juste après sa création, Kraken peut ne pas encore le renvoyer : on réessaie."""
        for i in range(tries):
            res = self.private("QueryOrders", txid=txid)
            if txid in res:
                return res[txid]
            time.sleep(1 + i * 0.5)
        raise KrakenError(f"ordre {txid} introuvable via QueryOrders")

    def pair_info(self, pair):
        if pair not in self._pairs:
            res = self.public("AssetPairs", pair=pair)
            k, v = next(iter(res.items()))
            self._pairs[pair] = dict(key=k, base=v["base"], quote=v["quote"],
                                     ordermin=float(v.get("ordermin", 0)), costmin=float(v.get("costmin", 0) or 0),
                                     lot_dec=int(v["lot_decimals"]), px_dec=int(v["pair_decimals"]))
        return self._pairs[pair]

    def candles(self, pair, interval):
        """Bougies clôturées de n'importe quel intervalle (minutes)."""
        res = self.public("OHLC", pair=pair, interval=interval)
        rows = next(v for k, v in res.items() if k != "last")
        now = time.time()
        return [(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])) for r in rows if int(r[0]) + interval * 60 <= now]

    def closed_candles(self, pair):
        """Bougies 4h clôturées : liste de (time, open, high, low, close). La dernière bougie Kraken est en cours, on l'enlève."""
        res = self.public("OHLC", pair=pair, interval=TF_MIN)
        rows = next(v for k, v in res.items() if k != "last")
        now = time.time()
        rows = [r for r in rows if int(r[0]) + TF_SEC <= now]
        return [(int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4])) for r in rows]


# ----------------------------------------------------------------------------- brokers
class PaperBroker:
    """Exécutions simulées. Le stop est vérifié sur le plus bas de la bougie suivante."""
    live = False

    def __init__(self, cfg: Config, state: dict):
        self.cfg = cfg
        state.setdefault("cash", cfg.capital)
        self.state = state

    def cash(self):
        return self.state["cash"] - self.state.get("margin", 0.0) if self.cfg.futures else self.state["cash"]

    def buy(self, pair, vol, px):
        maker = self.cfg.limit_entry
        fill = px if maker else px * (1 + self.cfg.slippage)
        cost = vol * fill
        fee = cost * (self.cfg.fee_maker if maker else self.cfg.fee)
        if self.cfg.futures:   # futures : on ne paie que les frais, la marge cost/levier est bloquée
            self.state["cash"] -= fee
            self.state["margin"] = self.state.get("margin", 0.0) + cost / self.cfg.leverage
        else:
            self.state["cash"] -= cost + fee
        return dict(vol=vol, price=fill, fee=fee)

    def place_stop(self, pair, vol, price):
        return None  # géré par check_stop

    def move_stop(self, pair, pos, price):
        return None

    def check_stop(self, pair, pos, candle):
        """candle = bougie clôturée depuis le dernier cycle. Renvoie le prix de sortie ou None."""
        _, o, h, l, c = candle
        if l <= pos["stop"]:
            px = min(pos["stop"], o) * (1 - self.cfg.slippage)  # gap sous le stop : sortie à l'ouverture
            return px
        return None

    def close(self, pair, pos, px):
        proceeds = pos["vol"] * px
        fee = proceeds * self.cfg.fee
        if self.cfg.futures:
            self.state["cash"] += pos["vol"] * (px - pos["entry"]) - fee
            self.state["margin"] = max(0.0, self.state.get("margin", 0.0) - pos["vol"] * pos["entry"] / self.cfg.leverage)
        else:
            self.state["cash"] += proceeds - fee
        return fee

    def equity(self, positions, prices):
        if self.cfg.futures:
            return self.state["cash"] + sum(p["vol"] * (prices[k] - p["entry"]) for k, p in positions.items())
        return self.state["cash"] + sum(p["vol"] * prices[k] for k, p in positions.items())


class LiveBroker:
    live = True

    def __init__(self, cfg: Config, api: Kraken, validate: bool):
        self.cfg, self.api, self.validate = cfg, api, validate

    def _balance(self):
        return {k: float(v) for k, v in self.api.private("Balance").items()}

    def cash(self):
        q = self.api.pair_info(self.cfg.pairs[0])["quote"]
        return self._balance().get(q, 0.0)

    def _order(self, **p):
        if self.validate:
            p["validate"] = "true"
        res = self.api.private("AddOrder", **p)
        log.info("  ordre %s → %s", p, res.get("descr", {}).get("order"))
        return (res.get("txid") or [None])[0]

    def _wait_closed(self, txid, tries=20):
        for _ in range(tries):
            o = self.api.query_order(txid)
            if o["status"] == "closed":
                return o
            if o["status"] in ("canceled", "expired"):
                raise KrakenError(f"ordre {txid} {o['status']}")
            time.sleep(1.5)
        raise KrakenError(f"ordre {txid} non exécuté après attente")

    def _bid(self, pair):
        return float(next(iter(self.api.public("Ticker", pair=pair).values()))["b"][0])

    def _buy_limit(self, pair, vol, info):
        """Achat maker : ordre limite post-only au meilleur prix acheteur, replacé chaque minute
        tant qu'il n'est pas exécuté, pendant limit_wait_s. Renvoie (volume exécuté, coût, frais)."""
        q = 10 ** info["lot_dec"]
        done = cost = fee = 0.0
        t_end = time.time() + self.cfg.limit_wait_s
        while time.time() < t_end:
            rest = math.floor(round((vol - done) * q, 6)) / q
            if rest < info["ordermin"]:
                break
            bid = self._bid(pair)
            try:
                txid = self._order(pair=pair, type="buy", ordertype="limit", oflags="post",
                                   price=f"{bid:.{info['px_dec']}f}", volume=f"{rest:.{info['lot_dec']}f}")
            except KrakenError as e:
                log.warning("  ordre limite refusé (%s) — nouvel essai", e)
                time.sleep(5)
                continue
            time.sleep(60)
            o = self.api.query_order(txid)
            if o["status"] not in ("closed", "canceled", "expired"):
                try:
                    self.api.private("CancelOrder", txid=txid)
                except KrakenError:
                    pass
                o = self.api.query_order(txid)
            ve = float(o.get("vol_exec", 0))
            if ve > 0:
                done += ve; cost += float(o.get("cost", 0)); fee += float(o.get("fee", 0))
                log.info("  limite %s : %.8g exécuté @ %s (maker)", txid, ve, o.get("price"))
        return done, cost, fee

    def buy(self, pair, vol, px):
        info = self.api.pair_info(pair)
        if self.validate:
            self._order(pair=pair, type="buy", ordertype="limit", oflags="post",
                        price=f"{px:.{info['px_dec']}f}", volume=f"{vol:.{info['lot_dec']}f}")
            return dict(vol=vol, price=px, fee=0.0, validated=True)
        done = cost = fee = 0.0
        if self.cfg.limit_entry:
            done, cost, fee = self._buy_limit(pair, vol, info)
        q = 10 ** info["lot_dec"]
        rest = math.floor(round((vol - done) * q, 6)) / q
        if rest >= info["ordermin"] and rest * px >= info["costmin"]:
            if self.cfg.limit_entry:
                log.warning("  %s : limite non exécutée en %d min — reste %.8g acheté au marché (taker)",
                            pair, self.cfg.limit_wait_s // 60, rest)
            txid = self._order(pair=pair, type="buy", ordertype="market", volume=f"{rest:.{info['lot_dec']}f}")
            o = self._wait_closed(txid)
            done += float(o["vol_exec"]); cost += float(o["cost"]); fee += float(o["fee"])
        if done <= 0:
            raise KrakenError("aucun achat exécuté")
        o = {"vol_exec": done, "price": cost / done, "fee": fee}
        vol_exec = float(o["vol_exec"])
        # volume réellement disponible (au cas où des frais seraient prélevés en base)
        avail = self._balance().get(info["base"], vol_exec)
        vol_ok = vol_exec if avail <= 0 else min(vol_exec, avail)   # solde pas encore à jour : on garde le volume exécuté
        return dict(vol=vol_ok, price=float(o["price"]), fee=float(o["fee"]))

    def place_stop(self, pair, vol, price):
        info = self.api.pair_info(pair)
        return self._order(pair=pair, type="sell", ordertype="stop-loss",
                           price=f"{price:.{info['px_dec']}f}", volume=f"{vol:.{info['lot_dec']}f}")

    def move_stop(self, pair, pos, price):
        """Remonte le stop : annule l'ancien ordre puis en pose un nouveau."""
        if pos.get("stop_txid") and not self.validate:
            try:
                self.api.private("CancelOrder", txid=pos["stop_txid"])
            except KrakenError as e:
                log.warning("  annulation stop %s : %s", pos["stop_txid"], e)
                st = self._status(pos["stop_txid"])
                if st == "closed":   # le stop a été exécuté entre-temps
                    return "FILLED"
        return self.place_stop(pair, pos["vol"], price)

    def _status(self, txid):
        try:
            return self.api.query_order(txid)["status"]
        except KrakenError:
            return None

    def check_stop(self, pair, pos, candle):
        txid = pos.get("stop_txid")
        if not txid or self.validate:
            # mode validate : on simule la touche du stop comme en paper
            return pos["stop"] if candle[3] <= pos["stop"] else None
        o = self.api.query_order(txid)
        if o["status"] == "closed":
            return float(o["price"])
        if o["status"] in ("canceled", "expired"):
            log.error("  %s : stop %s %s — repose immédiate", pair, txid, o["status"])
            pos["stop_txid"] = self.place_stop(pair, pos["vol"], pos["stop"])
        return None

    def close(self, pair, pos, px):
        return 0.0  # la vente est faite par l'ordre stop chez Kraken

    def emergency_sell(self, pair, pos):
        info = self.api.pair_info(pair)
        return self._order(pair=pair, type="sell", ordertype="market", volume=f"{pos['vol']:.{info['lot_dec']}f}")

    def equity(self, positions, prices):
        bal = self._balance()
        q = self.api.pair_info(self.cfg.pairs[0])["quote"]
        eq = bal.get(q, 0.0)
        for pair in self.cfg.pairs:
            base = self.api.pair_info(pair)["base"]
            eq += bal.get(base, 0.0) * prices.get(pair, 0.0)
        return eq


# ----------------------------------------------------------------------------- état
class Store:
    def __init__(self, mode):
        self.dir = HERE / "run"
        self.dir.mkdir(exist_ok=True)
        self.path = self.dir / f"state_{mode}.json"
        self.trades = self.dir / f"trades_{mode}.csv"
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.state.setdefault("positions", {})
        self.state.setdefault("last_bar", {})

    def save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, indent=2))
        os.replace(tmp, self.path)

    def log_trade(self, row: dict):
        new = not self.trades.exists()
        with self.trades.open("a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(row))
            if new:
                w.writeheader()
            w.writerow(row)


def ts(t):
    return time.strftime("%Y-%m-%d %H:%M", time.gmtime(t)) + "Z"


# ----------------------------------------------------------------------------- moteur
class Bot:
    def __init__(self, cfg: Config, market, broker, store: Store):
        self.cfg, self.market, self.broker, self.store = cfg, market, broker, store

    @property
    def positions(self):
        return self.store.state["positions"]

    def cycle(self):
        cfg = self.cfg
        prices, data = {}, {}
        for pair in cfg.pairs:
            cs = self.market.closed_candles(pair)
            if len(cs) < cfg.n_entry + cfg.atr_len + 2:
                log.warning("%s : historique insuffisant (%d bougies)", pair, len(cs))
                continue
            data[pair] = cs
            prices[pair] = cs[-1][4]

        for pair, cs in data.items():
            last = self.store.state["last_bar"].get(pair, 0)
            new = [c for c in cs if c[0] > last]
            if not new:
                log.info("%s : pas de nouvelle bougie clôturée (dernière %s)", pair, ts(cs[-1][0]))
                continue
            if not last:
                new = new[-1:]  # premier lancement : on ne traite que la dernière bougie, jamais l'historique
            elif len(new) > 1:
                log.warning("%s : %d bougies clôturées depuis le dernier cycle (bot arrêté ?)", pair, len(new))
            self._on_bar(pair, cs, new, prices)
            self.store.state["last_bar"][pair] = cs[-1][0]
            self.store.save()

        eq = self.broker.equity(self.positions, prices)
        self.store.state.setdefault("equity_log", []).append([int(time.time()), round(eq, 4)])
        self.store.state["equity_log"] = self.store.state["equity_log"][-500:]
        self.store.save()
        pos_txt = ", ".join(f"{p} {v['vol']:.6g}@{v['entry']:.6g} stop {v['stop']:.6g}" for p, v in self.positions.items()) or "aucune"
        log.info("Capital %.2f | positions : %s", eq, pos_txt)

    def _on_bar(self, pair, cs, new_bars, prices):
        cfg = self.cfg
        H = [c[2] for c in cs]; L = [c[3] for c in cs]; C = [c[4] for c in cs]
        bar = cs[-1]
        i = len(cs) - 1
        pos = self.positions.get(pair)

        # 1) position ouverte : le stop a-t-il été touché pendant cette bougie ?
        if pos:
            px, hit_bar = None, bar
            for b in new_bars:  # en paper on regarde chaque bougie écoulée ; en live l'ordre Kraken fait foi
                px = self.broker.check_stop(pair, pos, b)
                if px is not None:
                    hit_bar = b
                    break
            if px is not None:
                bar = hit_bar
                fee = self.broker.close(pair, pos, px)
                pnl = (px - pos["entry"]) * pos["vol"] - fee - pos.get("fee_in", 0)
                r_mult = (px - pos["entry"]) / (pos["entry"] - pos["stop0"]) if pos["entry"] > pos["stop0"] else 0
                log.info("%s SORTIE %s @ %.6g | P&L %.2f (%.2fR)", pair, ts(bar[0]), px, pnl, r_mult)
                self.store.log_trade(dict(pair=pair, entry_time=ts(pos["t"]), entry=pos["entry"], exit_time=ts(bar[0]),
                                          exit=round(px, 8), vol=pos["vol"], pnl=round(pnl, 4), r=round(r_mult, 2)))
                del self.positions[pair]
                return
            # remontée du stop suiveur : max(stop, plus bas des X dernières bougies)
            new_stop = max(pos["stop"], min(L[i - cfg.x_exit + 1: i + 1]))
            if new_stop > pos["stop"] * 1.0005:
                res = self.broker.move_stop(pair, pos, new_stop)
                if res == "FILLED":
                    log.warning("%s : stop exécuté pendant sa remontée — sera comptabilisé au cycle suivant", pair)
                    return
                if res:
                    pos["stop_txid"] = res
                log.info("%s stop %.6g → %.6g", pair, pos["stop"], new_stop)
                pos["stop"] = new_stop
            return

        # 2) pas de position : signal d'entrée ?
        hh = max(H[i - cfg.n_entry: i])
        tr_txt, tr_ok = "", True
        if cfg.trend_ema:
            e = ema(C, cfg.trend_ema)
            if e is None:
                log.warning("%s : seulement %d bougies, EMA %d impossible — achat bloqué", pair, len(C), cfg.trend_ema)
                tr_ok, tr_txt = False, " | EMA indisponible"
            else:
                tr_ok = C[i] > e
                tr_txt = f" | EMA{cfg.trend_ema} {e:.6g} ({'au-dessus' if tr_ok else 'en dessous'}, {(C[i] / e - 1) * 100:+.2f}%)"
        if C[i] <= hh:
            log.info("%s %s close %.6g | canal haut %.6g (%.2f%%)%s — pas de signal", pair, ts(bar[0]), C[i], hh, (C[i] / hh - 1) * 100, tr_txt)
            return
        if not tr_ok:
            log.info("%s %s close %.6g > canal haut %.6g mais sous la tendance%s — cassure FILTRÉE, pas d'achat", pair, ts(bar[0]), C[i], hh, tr_txt)
            return
        atr = atr_wilder(H, L, C, cfg.atr_len)[i]
        dist = cfg.k_atr * atr
        stop0 = C[i] - dist
        eq = self.broker.equity(self.positions, prices)
        vol = cfg.risk * eq / dist
        lev = cfg.leverage if cfg.futures else 1
        cap = min(cfg.max_alloc * eq * lev, self.broker.cash() * 0.98 * lev) / C[i]
        vol = min(vol, cap)
        info = self.market.pair_info(pair)
        if vol < info["ordermin"] or vol * C[i] < info["costmin"]:
            need = max(info["ordermin"], info["costmin"] / C[i] if info["costmin"] else 0)
            if need * dist <= cfg.max_risk_min_order * eq and need <= cap:
                log.info("%s : taille portée au minimum Kraken %.8g (risque %.1f%%)", pair, need, need * dist / eq * 100)
                vol = need
            else:
                log.warning("%s SIGNAL ignoré : taille %.8g < minimum %.8g (risque trop élevé ou capital insuffisant)", pair, vol, need)
                return
        log.info("%s SIGNAL ACHAT %s close %.6g > %.6g | ATR %.6g stop %.6g | vol %.8g (≈%.2f)",
                 pair, ts(bar[0]), C[i], hh, atr, stop0, vol, vol * C[i])
        try:
            fill = self.broker.buy(pair, vol, C[i])
        except KrakenError as e:
            log.error("%s : achat refusé : %s", pair, e)
            return
        # comme dans le backtest, le stop actif dès la bougie suivante est max(stop initial, plus bas des X bougies)
        if fill["price"] - dist < stop0:  # exécution plus basse que la clôture : on garde la même distance au prix payé
            stop0 = fill["price"] - dist
        stop = max(stop0, min(L[i - cfg.x_exit + 1: i + 1]))
        stop = min(stop, fill["price"] * 0.995)   # jamais un stop au-dessus (ou collé) du prix d'achat
        pos = dict(vol=fill["vol"], entry=fill["price"], stop=stop, stop0=stop0, t=bar[0], fee_in=fill["fee"])
        try:
            pos["stop_txid"] = self.broker.place_stop(pair, pos["vol"], stop)
        except KrakenError as e:
            log.critical("%s : impossible de poser le stop (%s) — VENTE D'URGENCE", pair, e)
            if self.broker.live:
                self.broker.emergency_sell(pair, pos)
            return
        self.positions[pair] = pos
        log.info("%s ACHETÉ %.8g @ %.6g (frais %.4f) — stop %.6g", pair, pos["vol"], pos["entry"], fill["fee"], stop)


# ----------------------------------------------------------------------------- lancement
def load_env():
    for p in (HERE / ".env", HERE.parent / ".env"):
        if p.exists():
            for line in p.read_text().splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


# Noms acceptés pour les clés futures : le premier est le nom officiel, les autres sont des variantes
# rencontrées dans des .env écrits à la main (12/12/2026 : bot arrêté faute de reconnaître ces noms).
FUT_KEY_NAMES = ("KRAKEN_FUT_KEY", "KRAKEN_FUT_API_KEY", "KRAKEN_FUTURE_API_KEY", "KRAKEN_FUTURES_API_KEY")
FUT_SECRET_NAMES = ("KRAKEN_FUT_SECRET", "KRAKEN_FUT_API_SECRET", "KRAKEN_FUTURE_API_SECRET", "KRAKEN_FUTURES_API_SECRET")


def env_first(names):
    """(nom, valeur) de la première variable non vide parmi names, sinon (None, "")."""
    for n in names:
        v = os.environ.get(n, "").strip()
        if v:
            return n, v
    return None, ""


def futures_keys():
    """Clés futures : variables futures (noms ou variantes), à défaut la clé spot (avec avertissement)."""
    kn, key = env_first(FUT_KEY_NAMES)
    sn, secret = env_first(FUT_SECRET_NAMES)
    if key and secret:
        if kn != FUT_KEY_NAMES[0] or sn != FUT_SECRET_NAMES[0]:
            log.warning("clés futures lues sous %s / %s : renommer en %s / %s dans live/.env",
                        kn, sn, FUT_KEY_NAMES[0], FUT_SECRET_NAMES[0])
        return key, secret
    key, secret = os.environ.get("KRAKEN_API_KEY", ""), os.environ.get("KRAKEN_API_SECRET", "")
    if key and secret:
        log.warning("aucune clé futures (%s / %s) : essai avec la clé spot KRAKEN_API_KEY, "
                    "généralement refusée par Kraken Futures", FUT_KEY_NAMES[0], FUT_SECRET_NAMES[0])
    return key, secret


def setup_logging(mode, verbose):
    (HERE / "run").mkdir(exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%Y-%m-%d %H:%M:%S")
    log.setLevel(logging.DEBUG if verbose else logging.INFO)
    sh = logging.StreamHandler(sys.stdout); sh.setFormatter(fmt); log.addHandler(sh)
    fh = logging.handlers.RotatingFileHandler(HERE / "run" / f"bot_{mode}.log", maxBytes=2_000_000, backupCount=5)
    fh.setFormatter(fmt); log.addHandler(fh)


def show_balance(api, cfg):
    """Teste les clés : soldes non nuls, valeur en devise de cotation, ordres ouverts."""
    key = api.key
    print(f"clé API : {key[:4]}…{key[-4:]}" if len(key) > 8 else "clé API : ABSENTE (KRAKEN_API_KEY)")
    try:
        bal = {k: float(v) for k, v in api.private("Balance").items()}
    except Exception as e:
        print(f"ÉCHEC Balance : {e}")
        if "Permission" in str(e):
            print("→ ajouter la permission « Query Funds » à la clé")
        elif "Invalid key" in str(e) or "Invalid signature" in str(e):
            print("→ vérifier KRAKEN_API_KEY / KRAKEN_API_SECRET (espaces, guillemets, clé révoquée)")
        elif "CERTIFICATE_VERIFY_FAILED" in str(e):
            print("→ certificats SSL absents pour ce Python : pip3 install certifi  (ou lancer « Install Certificates.command » du dossier Python)")
        elif "Invalid nonce" in str(e):
            print("→ cette clé a déjà servi à un autre outil avec un nonce plus grand (ex. serveur MCP Kraken, ccxt) :")
            print("  créer une clé API dédiée au bot, ou régler « Nonce window » de la clé sur Kraken")
        return 2
    print("Balance : OK")
    try:
        quote = api.pair_info(cfg.pairs[0])["quote"]
    except Exception as e:
        quote = None
        print(f"(info paire indisponible : {e})")
    total = 0.0
    for asset, amt in sorted(bal.items()):
        if amt <= 0:
            continue
        val = ""
        if quote and asset == quote:
            total += amt; val = f"= {amt:.2f}"
        else:
            for pair in cfg.pairs:
                try:
                    info = api.pair_info(pair)
                    if info["base"] == asset:
                        px = float(next(iter(api.public("Ticker", pair=pair).values()))["c"][0])
                        total += amt * px; val = f"≈ {amt * px:.2f} ({pair} {px:g})"
                except Exception:
                    pass
        print(f"  {asset:<8} {amt:>16.8f} {val}")
    if quote:
        print(f"Total bot ({quote} + paires {','.join(cfg.pairs)}) ≈ {total:.2f}")
    for method, perm in (("OpenOrders", "Query Open Orders & Trades"), ("ClosedOrders", "Query Closed Orders & Trades")):
        try:
            res = api.private(method)
            print(f"{method} : OK ({len(res.get('open' if method == 'OpenOrders' else 'closed', {}))} ordres)")
        except Exception as e:
            print(f"{method} : ÉCHEC {e} → permission « {perm} » ?")
    print("Note : la permission de passer des ordres se teste avec  --mode live --validate --once")
    return 0


def test_trade(api, cfg, pair, minutes, k=2.0, x=10, yes=False):
    """Vrai trade de test : achat au marché du minimum, stop-loss chez Kraken basé sur les bougies 1 min
    (2 x ATR20 puis suiveur = plus bas des 10 dernières bougies 1 min), remonté chaque minute.
    Fin : stop touché, ou au bout de `minutes` -> annulation du stop et vente au marché."""
    import math
    info = api.pair_info(pair)
    cs = api.candles(pair, 1)
    H = [c[2] for c in cs]; L = [c[3] for c in cs]; C = [c[4] for c in cs]
    px = float(next(iter(api.public("Ticker", pair=pair).values()))["c"][0])
    atr1 = atr_wilder(H, L, C, 20)[-1]
    need = max(info["ordermin"], (info["costmin"] / px) if info["costmin"] else 0) * 1.10
    q = 10 ** info["lot_dec"]
    vol = math.ceil(round(need * q, 6)) / q
    dist = max(k * atr1, px * 0.003)               # au moins 0,3 % pour ne pas sortir sur le bruit
    stop = max(px - dist, min(L[-x:]) if len(L) >= x else px - dist)
    stop = min(stop, px * 0.997)
    log.warning("TEST TRADE %s : achat %.*f (~%.2f USDC) au marché, stop initial %.*f (%.2f %% sous %g), durée max %d min",
                pair, info["lot_dec"], vol, vol * px, info["px_dec"], stop, (1 - stop / px) * 100, px, minutes)
    if not yes:
        if input("Ordre RÉEL. Taper OUI pour confirmer : ").strip() != "OUI":
            print("annulé"); return 1
    broker = LiveBroker(cfg, api, validate=False)
    fill = broker.buy(pair, vol, px)
    e = fill["price"]; vol = fill["vol"]
    log.info("ACHETÉ %.*f %s @ %g (frais %.4f USDC)", info["lot_dec"], vol, pair, e, fill["fee"])
    # le stop se calcule sur le prix réellement payé (le marché a pu bouger pendant la confirmation)
    stop = min(stop, e - dist, e * 0.997)
    pos = dict(vol=vol, entry=e, stop=stop)
    try:
        pos["stop_txid"] = broker.place_stop(pair, vol, stop)
    except KrakenError as err:
        log.critical("stop refusé (%s) — revente immédiate", err)
        broker.emergency_sell(pair, pos); return 2
    log.info("STOP posé chez Kraken : %s @ %.*f", pos["stop_txid"], info["px_dec"], stop)
    t_end = time.time() + minutes * 60
    last_bar = cs[-1][0]
    exit_px, reason = None, None
    try:
        while time.time() < t_end:
            time.sleep(max(5, 60 - time.time() % 60 + 3))          # juste après chaque clôture de minute
            o = api.query_order(pos["stop_txid"])
            if o["status"] == "closed":
                exit_px, reason = float(o["price"]), "stop touché"; break
            cs = api.candles(pair, 1)
            if cs[-1][0] == last_bar:
                continue
            last_bar = cs[-1][0]
            lo = min(c[3] for c in cs[-x:]); last = cs[-1][4]
            new_stop = max(pos["stop"], min(lo, last * 0.997))
            if new_stop > pos["stop"] * 1.0002:
                res = broker.move_stop(pair, pos, new_stop)
                if res == "FILLED":
                    o = api.query_order(pos["stop_txid"])
                    exit_px, reason = float(o["price"]), "stop touché"; break
                pos["stop_txid"] = res
                log.info("  %s close %g | stop %.*f → %.*f", ts(last_bar), last, info["px_dec"], pos["stop"], info["px_dec"], new_stop)
                pos["stop"] = new_stop
            else:
                log.info("  %s close %g | P&L latent %+.3f %% | stop %.*f", ts(last_bar), last, (last / e - 1) * 100, info["px_dec"], pos["stop"])
    except KeyboardInterrupt:
        log.warning("interruption : sortie au marché")
    if exit_px is None:
        try:
            api.private("CancelOrder", txid=pos["stop_txid"])
        except KrakenError as err:
            o = api.query_order(pos["stop_txid"])
            if o["status"] == "closed":
                exit_px, reason = float(o["price"]), "stop touché"
            else:
                log.error("annulation du stop impossible : %s", err)
        if exit_px is None:
            txid = broker.emergency_sell(pair, pos)
            o = broker._wait_closed(txid)
            exit_px, reason = float(o["price"]), f"fin des {minutes} min (vente au marché)"
    pnl = (exit_px - e) * vol
    log.warning("FIN TEST TRADE %s : %s @ %g | brut %+.4f USDC (%+.3f %%) hors frais de sortie",
                pair, reason, exit_px, pnl, (exit_px / e - 1) * 100)
    log.info("Vérifie sur Kraken : Historique des trades (2 lignes) et aucun ordre ouvert restant sur %s", pair)
    return 0


def test_orders(api, cfg):
    """Envoie à Kraken des ordres avec validate=true : vérifiés (permissions, formats, minimums) mais jamais exécutés."""
    import math
    ok = True
    for pair in cfg.pairs:
        print(f"--- {pair}")
        try:
            info = api.pair_info(pair)
            px = float(next(iter(api.public("Ticker", pair=pair).values()))["c"][0])
        except Exception as e:
            print(f"  données paire indisponibles : {e}"); ok = False; continue
        need = max(info["ordermin"], (info["costmin"] / px) if info["costmin"] else 0) * 1.05
        q = 10 ** info["lot_dec"]
        vol = math.ceil(round(need * q, 6)) / q
        stop = px * 0.95
        print(f"  prix {px:g} | minimum {info['ordermin']:g} (coût min {info['costmin']:g}) → test avec {vol:.{info['lot_dec']}f} ≈ {vol * px:.2f}")
        tests = [("achat market", dict(pair=pair, type="buy", ordertype="market", volume=f"{vol:.{info['lot_dec']}f}")),
                 ("stop-loss vente", dict(pair=pair, type="sell", ordertype="stop-loss",
                                          price=f"{stop:.{info['px_dec']}f}", volume=f"{vol:.{info['lot_dec']}f}"))]
        for label, params in tests:
            try:
                res = api.private("AddOrder", validate="true", **params)
                print(f"  {label:<16} VALIDÉ  : {res.get('descr', {}).get('order')}")
            except Exception as e:
                ok = False
                msg = str(e)
                hint = ""
                if "Permission" in msg:
                    hint = " → ajouter la permission « Create & Modify Orders » à la clé"
                elif "Insufficient funds" in msg:
                    hint = " → fonds insuffisants (normal pour le stop si tu ne détiens pas encore l'actif)"
                elif "volume minimum" in msg or "Invalid arguments:volume" in msg:
                    hint = " → volume sous le minimum de la paire"
                print(f"  {label:<16} REFUSÉ  : {msg}{hint}")
    print("Aucun ordre n'a été exécuté (validate=true)." )
    return 0 if ok else 2


def fut_check(fut, cfg):
    """Teste l'accès futures : contrats, prix, clé API, marge, positions."""
    print("--- contrats")
    for sym in ("PF_XBTUSD", "PF_SOLUSD", "PF_XRPUSD"):
        try:
            info = fut.pair_info(sym); t = fut.ticker(sym)
            print(f"  {sym:10s} dernier {t.get('last')}  taille min {info['ordermin']}  (≈ {info['ordermin'] * float(t.get('last') or 0):.2f} $)  tick {info['tick']}  funding {t.get('fundingRate')}")
        except Exception as e:
            print(f"  {sym}: {e}")
    print("--- compte (clé API)")
    key = fut.key
    print(f"  clé : {key[:4]}…{key[-4:]}" if len(key) > 8 else "  clé : ABSENTE")
    try:
        acc = fut.accounts()
        print(f"  comptes : {list(acc)}")
        flex = acc.get("flex") or {}
        for k in ("portfolioValue", "availableMargin", "balanceValue", "initialMargin"):
            if k in flex:
                print(f"  {k:16s} {flex[k]}")
        print(f"  positions ouvertes : {list(fut.positions()) or 'aucune'}")
        print(f"  ordres ouverts : {len(fut.open_orders())}")
        print("ACCÈS FUTURES : OK")
        return 0
    except Exception as e:
        print(f"  ÉCHEC : {e}")
        print("  → créer une clé API futures (General API : Full Access, Withdrawal : No Access) et la mettre dans")
        print("    live/.env sous KRAKEN_FUT_KEY / KRAKEN_FUT_SECRET")
        return 2


def fut_test_trade(fut, sym, yes=False):
    """Vrai trade minimal : achat au marché de la taille minimale, stop reduceOnly 0,5 % dessous,
    remontée du stop au bout de 2 min (editorder), puis annulation du stop et clôture reduceOnly."""
    info = fut.pair_info(sym)
    px = float(fut.ticker(sym)["last"])
    size = info["ordermin"]
    print(f"TEST FUTURES {sym} : achat {size} (≈ {size * px:.2f} $) au marché, stop à -0,5 %, durée ~3 min")
    if not yes and input("Ordre RÉEL. Taper OUI : ").strip() != "OUI":
        return 1
    fut.set_max_leverage_1(sym)
    fmt_s = lambda x: f"{x:.{info['lot_dec']}f}"
    fmt_p = lambda x: f"{math.floor(x / info['tick']) * info['tick']:.{info['px_dec']}f}"
    st = fut.send(orderType="mkt", symbol=sym, side="buy", size=fmt_s(size))
    print(f"  achat : {st.get('status')} ({st.get('order_id')})")
    pos = None
    for _ in range(10):
        pos = fut.positions().get(sym)
        if pos:
            break
        time.sleep(1)
    if not pos:
        print("  position introuvable — vérifie sur Kraken"); return 2
    entry = float(pos["price"]); print(f"  position : {pos['side']} {pos['size']} @ {entry}")
    stop = entry * 0.995
    sid = fut.send(orderType="stp", symbol=sym, side="sell", size=fmt_s(float(pos["size"])), stopPrice=fmt_p(stop),
                   reduceOnly="true", triggerSignal="last").get("order_id")
    print(f"  stop posé @ {fmt_p(stop)} ({sid})")
    try:
        time.sleep(120)
        if not fut.positions().get(sym):
            f = fut.last_fill(sym, "sell"); print(f"  stop touché @ {f and f.get('price')}"); return 0
        stop2 = max(stop, float(fut.ticker(sym)["last"]) * 0.996)
        fut.edit_stop(sid, fmt_p(stop2)); print(f"  stop remonté (editorder) @ {fmt_p(stop2)}")
        time.sleep(60)
    except KeyboardInterrupt:
        print("  interruption")
    if fut.positions().get(sym):
        try:
            fut.cancel(sid); print("  stop annulé")
        except Exception as e:
            print(f"  annulation du stop : {e}")
        st = fut.send(orderType="mkt", symbol=sym, side="sell", size=fmt_s(float(pos["size"])), reduceOnly="true")
        print(f"  clôture reduceOnly : {st.get('status')}")
    time.sleep(2)
    f = fut.last_fill(sym, "sell")
    print(f"  sortie @ {f and f.get('price')} | positions restantes : {list(fut.positions()) or 'aucune'} | ordres ouverts : {len(fut.open_orders())}")
    return 0


def sleep_until_next_bar(delay):
    nxt = (int(time.time()) // TF_SEC + 1) * TF_SEC + delay
    log.info("prochain cycle %s (dans %.0f min)", ts(nxt), (nxt - time.time()) / 60)
    while time.time() < nxt:
        time.sleep(min(60, max(1, nxt - time.time())))


def main(argv=None):
    ap = argparse.ArgumentParser(description="Bot breakout Donchian 4h — Kraken spot (paper/live)")
    ap.add_argument("--mode", choices=["paper", "live"], default="paper")
    ap.add_argument("--pairs", default="XBTUSDC,SOLUSDC,XRPUSDC")
    ap.add_argument("--risk", type=float, default=0.05)
    ap.add_argument("--max-alloc", type=float, default=1.0, help="part max du capital par position (1.0 = tout le capital)")
    ap.add_argument("--tf", type=int, default=1440, choices=[60, 240, 1440], help="unité de temps en minutes (240 = 4h, 1440 = 1D)")
    ap.add_argument("--exit", type=int, default=10, help="canal du stop suiveur (bougies)")
    ap.add_argument("--trend-ema", type=int, default=0, help="filtre de tendance : n'acheter que si clôture > EMA N (ex. 200 ; 0 = aucun)")
    ap.add_argument("--leverage", type=int, default=1, choices=[1, 2, 3, 4, 5], help="futures : levier max en marge isolée (défaut 1)")
    ap.add_argument("--exchange", choices=["spot", "futures"], default="spot", help="spot (Kraken Pro) ou futures (perpétuels PF_*, levier x1)")
    ap.add_argument("--fut-check", action="store_true", help="futures : teste la clé API, la marge, les contrats, puis sortie")
    ap.add_argument("--fut-test-trade", metavar="CONTRAT", help="futures : VRAI trade minimal (ex. PF_XBTUSD) avec stop, remontée, sortie")
    ap.add_argument("--market-entry", action="store_true", help="achat au marché (taker 0,8 %%) au lieu de l'ordre limite maker")
    ap.add_argument("--fees", action="store_true", help="affiche les frais réels Kraken de ton compte pour chaque paire")
    ap.add_argument("--entry", type=int, default=20, help="canal d'entrée en bougies 4h (55 = classique, 30 = entrée plus tôt)")
    ap.add_argument("--capital", type=float, default=38.36, help="capital initial (paper)")
    ap.add_argument("--once", action="store_true", help="un seul cycle puis sortie")
    ap.add_argument("--validate", action="store_true", help="live : ordres validés par Kraken mais non exécutés")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--balance", action="store_true", help="teste les clés API : soldes, ordres ouverts, puis sortie")
    ap.add_argument("--test-trade", metavar="PAIRE", help="VRAI trade de test 1 min (ex. XRPUSDC) : achat minimum + stop suiveur 1 min")
    ap.add_argument("--minutes", type=int, default=15, help="durée max du test trade")
    ap.add_argument("--yes", action="store_true", help="pas de confirmation interactive")
    ap.add_argument("--sell", nargs=2, metavar=("PAIRE", "VOLUME"), help="vente au marché de secours (ex. --sell XRPUSDC 4.4)")
    ap.add_argument("--test-order", action="store_true", help="fait VALIDER par Kraken (sans exécution) un achat minimum + son stop-loss par paire")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)

    global TF_MIN, TF_SEC
    TF_MIN, TF_SEC = a.tf, a.tf * 60
    cfg = Config(pairs=a.pairs.split(","), risk=a.risk, capital=a.capital, n_entry=a.entry, x_exit=a.exit, max_alloc=a.max_alloc, limit_entry=not a.market_entry, trend_ema=a.trend_ema)
    if a.exchange == "futures":
        from kraken_futures import SPOT_TO_PERP
        cfg.pairs = [SPOT_TO_PERP.get(p, p) for p in cfg.pairs]
        cfg.fee, cfg.fee_maker, cfg.limit_entry = 0.0005, 0.0002, False
        cfg.futures, cfg.leverage = True, a.leverage
    tag = "test_trade" if a.test_trade else a.mode + ("_validate" if a.validate else "") + ("" if a.tf == 240 else f"_{a.tf}")
    if a.exchange == "futures":
        tag = "fut_" + tag
    setup_logging(tag, a.verbose)
    store = Store(tag)

    if a.status:
        print(json.dumps({k: v for k, v in store.state.items() if k != "equity_log"}, indent=2))
        el = store.state.get("equity_log", [])
        if el:
            print(f"capital : {el[0][1]:.2f} → {el[-1][1]:.2f}")
        return 0

    load_env()
    api = Kraken(os.environ.get("KRAKEN_API_KEY", ""), os.environ.get("KRAKEN_API_SECRET", ""))
    if a.balance:
        return show_balance(api, cfg)
    if a.fees:
        res = api.private("TradeVolume", pair=",".join(cfg.pairs))
        print(f"volume 30 j : {res.get('volume')} {res.get('currency')}")
        for k, v in (res.get("fees") or {}).items():
            mk = (res.get("fees_maker") or {}).get(k, {})
            print(f"  {k:10s} taker {v.get('fee')} %   maker {mk.get('fee', '?')} %")
        return 0
    if a.test_order:
        return test_orders(api, cfg)
    if a.sell:
        pair, vol = a.sell[0], float(a.sell[1])
        if input(f"VENTE RÉELLE au marché de {vol} {pair}. Taper OUI : ").strip() != "OUI":
            return 1
        b = LiveBroker(cfg, api, validate=False)
        o = b._wait_closed(b.emergency_sell(pair, dict(vol=vol)))
        log.warning("VENDU %s %s @ %s (frais %s)", o["vol_exec"], pair, o["price"], o["fee"])
        return 0
    if a.test_trade:
        return test_trade(api, cfg, a.test_trade, a.minutes, yes=a.yes)
    fut = None
    if a.exchange == "futures" or a.fut_check or a.fut_test_trade:
        from kraken_futures import KrakenFutures, FuturesMarket, FuturesBroker
        fut = KrakenFutures(*futures_keys(), ssl_ctx=SSL_CTX)
        if a.fut_check:
            return fut_check(fut, cfg)
        if a.fut_test_trade:
            return fut_test_trade(fut, a.fut_test_trade.upper(), yes=a.yes)
    if a.exchange == "futures":
        market = FuturesMarket(fut, TF_MIN)
        if a.mode == "live":
            broker = FuturesBroker(cfg, fut, a.validate)
            try:
                fut.available_margin()
            except Exception as e:
                log.critical("clé API futures refusée ou Kraken Futures injoignable : %s", e)
                return 2
            log.warning("MODE LIVE FUTURES%s — contrats %s, UT %d min, risque %.1f%%, alloc max %.0f%%, canal %d/%d, levier x%d (marge isolée), filtre EMA %s",
                        " (validate)" if a.validate else "", cfg.pairs, TF_MIN, cfg.risk * 100, cfg.max_alloc * 100, cfg.n_entry, cfg.x_exit, cfg.leverage, cfg.trend_ema or "aucun")
        else:
            broker = PaperBroker(cfg, store.state)
            log.info("MODE PAPER FUTURES — contrats %s, capital %.2f, UT %d min, canal %d/%d, levier x%d, filtre EMA %s", cfg.pairs, store.state["cash"], TF_MIN, cfg.n_entry, cfg.x_exit, cfg.leverage, cfg.trend_ema or "aucun")
        bot = Bot(cfg, market, broker, store)
        while True:
            try:
                bot.cycle()
            except Exception as e:
                log.exception("cycle en erreur : %s", e)
            if a.once:
                return 0
            sleep_until_next_bar(cfg.delay_s)
    if a.mode == "live":
        broker = LiveBroker(cfg, api, a.validate)
        try:
            api.private("Balance")  # vérifie les clés tout de suite
        except Exception as e:
            log.critical("clés API refusées ou Kraken injoignable : %s", e)
            return 2
        log.warning("MODE LIVE%s — paires %s, UT %d min, risque %.1f%%, alloc max %.0f%%, canal %d/%d", " (validate)" if a.validate else "", cfg.pairs, TF_MIN, cfg.risk * 100, cfg.max_alloc * 100, cfg.n_entry, cfg.x_exit)
    else:
        broker = PaperBroker(cfg, store.state)
        log.info("MODE PAPER — paires %s, capital %.2f, risque %.1f%%, alloc max %.0f%%, canal %d/%d", cfg.pairs, store.state["cash"], cfg.risk * 100, cfg.max_alloc * 100, cfg.n_entry, cfg.x_exit)

    bot = Bot(cfg, api, broker, store)
    while True:
        try:
            bot.cycle()
        except Exception as e:  # le bot ne doit jamais mourir sur une erreur réseau
            log.exception("cycle en erreur : %s", e)
        if a.once:
            return 0
        sleep_until_next_bar(cfg.delay_s)


if __name__ == "__main__":
    sys.exit(main())
