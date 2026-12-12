# Bot breakout 4h — Kraken spot (paper / live)

Bot autonome, sans interface graphique, sans dépendance (Python 3.9+ standard).
Indépendant du reste du projet `tradingbot`.

## Stratégie

| Élément | Règle |
|---|---|
| Unité de temps | **1D** (bougies journalières clôturées, à 00:00 UTC). `--tf 240` pour revenir en 4h |
| Entrée long | clôture > plus haut des 20 bougies précédentes (`--entry`) |
| Stop initial | entrée − 2 × ATR(20) |
| Stop suiveur | max(stop, plus bas des 10 dernières bougies, `--exit`), remonté à chaque bougie, jamais baissé |
| Taille | 5 % du capital risqué jusqu'au stop (`--risk`), jusqu'à 100 % du capital (`--max-alloc`) → en pratique tout le capital, une seule position à la fois |
| Paires | XBTUSDC, SOLUSDC, XRPUSDC (spot, long uniquement, cotation USDC) |

En **live**, le stop est un vrai ordre `stop-loss` posé chez Kraken juste après l'achat :
il reste actif même si le bot ou le Mac s'arrête. À chaque bougie, le bot annule et repose le stop plus haut.
Si le stop ne peut pas être posé, le bot revend immédiatement au marché.

Si la taille calculée est sous le minimum d'ordre Kraken, le bot monte au minimum
tant que le risque reste ≤ 3 % du capital, sinon il ignore le signal (log `SIGNAL ignoré`).

## Lancement

```bash
cd ~/tradingbot/live

# Paper (données réelles Kraken, exécutions simulées, 38,36 USDC fictifs)
python3 breakout_bot.py --mode paper

# Live, ordres validés par Kraken mais NON exécutés (test des clés et des formats)
python3 breakout_bot.py --mode live --validate --once

# Live réel
python3 breakout_bot.py --mode live

# Test des clés API (soldes + ordres ouverts)
python3 breakout_bot.py --balance

# Test des ordres : validés par Kraken, jamais exécutés
python3 breakout_bot.py --test-order

# État (positions, stops, capital)
python3 breakout_bot.py --mode paper --status
python3 breakout_bot.py --mode live --status
```

Options : `--max-alloc 1.0` (tout le capital par position), `--entry 30` (canal d'entrée plus court, entre plus tôt dans un rebond), `--pairs XBTUSDC,SOLUSDC,XRPUSDC`, `--risk 0.01`, `--capital 30` (paper), `--once` (un cycle puis sortie), `-v`.

Le bot se réveille 90 s après chaque clôture 4h (00h, 04h, 08h… UTC).
Au premier lancement il ne traite que la dernière bougie : il ne rejoue jamais l'historique.

Paper et live peuvent tourner en même temps (fichiers d'état séparés) : c'est le but, pour comparer.

### En tâche de fond sur le Mac mini

```bash
nohup python3 breakout_bot.py --mode paper > /dev/null 2>&1 &
nohup python3 breakout_bot.py --mode live  > /dev/null 2>&1 &
tail -f run/bot_live.log
```

## Clés API (live)

Le bot lit `KRAKEN_API_KEY` et `KRAKEN_API_SECRET` dans l'environnement, puis dans `live/.env`, puis dans `../.env`.

> ⚠️ **`live/.env` contient tout** : clés spot, clés futures et réglages SMTP du rapport quotidien.
> Partir de `.env.example` (`cp .env.example .env`) et **toujours compléter le fichier, jamais le remplacer**.
> Le service lancé au démarrage du Mac ne voit que ce fichier : une clé exportée dans le terminal fonctionne
> tant que le bot tourne, puis disparaît au premier redémarrage (panne du 11/12/2026).
> Le bot ne relit `.env` qu'au démarrage : après une modification,
> `launchctl kickstart -k gui/$(id -u)/com.bruno.breakoutbot.live`.

Créer une clé **dédiée** au bot sur Kraken avec uniquement :
- Query Funds
- Query Open Orders & Trades / Query Closed Orders & Trades
- Create & Modify Orders / Cancel & Close Orders

**Jamais** la permission Withdraw Funds.

## Fichiers produits (`live/run/`)

| Fichier | Contenu |
|---|---|
| `bot_<mode>.log` | journal complet (rotation 5 × 2 Mo) |
| `trades_<mode>.csv` | un trade clôturé par ligne : entrée, sortie, P&L, multiple de R |
| `state_<mode>.json` | positions ouvertes, stops, identifiants d'ordre, historique du capital |

Ne pas supprimer `state_live.json` avec une position ouverte : c'est lui qui contient l'identifiant de l'ordre stop.

## Vérifications faites

- Replay : rejoue 4 mois de bougies 4h dans le bot en paper — résultats identiques au backtest
  à quelques centièmes près (BTC +5,1 % / backtest +5,2 %, SOL +21,8 / +22,2 %, XRP +24,7 / +25,1 %, long seul).
- Mock live : déroule le mode live contre une fausse API Kraken (achat, pose du stop,
  remontée, déclenchement) — 30 € → 30,88 € sur BTC, 5 trades.

## Limites connues

- Long uniquement (spot) : pas de short. Le backtest montre que les shorts portaient une bonne partie du gain.
- Frais de sortie non soustraits du P&L affiché en live (ils le sont sur le solde Kraken).
- Entre l'annulation et la repose du stop (≈ 1 s), la position n'est pas protégée.
- Stratégie validée sur 4 mois seulement : c'est un test d'exécution, pas une stratégie prouvée.

## Service automatique (démarrage avec le Mac)

```bash
cd ~/tradingbot/live
pkill -f breakout_bot.py        # arrêter les instances lancées à la main
./install_service.sh            # installe live + paper (ou : ./install_service.sh paper)
./install_service.sh status     # état
./install_service.sh uninstall  # tout arrêter et supprimer
```

- LaunchAgent macOS (`~/Library/LaunchAgents/com.bruno.breakoutbot.<mode>.plist`) : démarre à l'ouverture de session,
  redémarre en cas de plantage, et empêche la mise en veille (`caffeinate -i`) tant qu'il tourne.
- Pour un démarrage au boot sans intervention : activer l'ouverture de session automatique
  (Réglages système → Utilisateurs et groupes) et, sur un portable, laisser l'écran se mettre en veille mais pas le Mac.
- Le service utilise le Python du venv `live/venv` s'il existe, sinon celui du terminal ; il doit avoir un `certifi`
  utilisable (vérifié à l'installation). Forcer un autre Python : `PYTHON=/chemin/python ./install_service.sh`.
- Avant d'installer le live, le script vérifie que les clés sont dans `live/.env` et lance le test des clés
  **sans les variables du terminal** (comme au démarrage du Mac) ; en cas d'échec, l'erreur est affichée.
- Modifier les options : éditer la ligne `ProgramArguments` du .plist, ou relancer l'installation après avoir changé les valeurs par défaut du bot.

## Pourquoi le journalier (20/11/2026)

Les frais réels du compte (`--fees`) sont de **0,80 % en taker** et 0,40 % en maker (palier < 10 000 $ / 30 jours).
Avec ces frais, le breakout 4h (≈ 250 trades en 9 ans) perd 75 à 80 % ; le breakout **1D 20/10** (≈ 50 trades) bat
l'achat-conservation sur BTC, ETH, XRP et SOL depuis 2018 (testé dans Quant Terminal et en Python).

## Achat en ordre limite (maker)

Par défaut, l'achat se fait par **ordre limite post-only** au meilleur prix acheteur (frais maker 0,40 % au lieu de 0,80 %),
replacé chaque minute pendant 15 minutes au maximum. Ce qui n'est pas exécuté au bout de 15 minutes est acheté au marché,
pour ne jamais rater un signal. Les stops restent des ordres au marché (taker 0,80 %) pour garantir la sortie.
`--market-entry` revient à l'achat au marché immédiat.

## Futures Kraken (perpétuels, frais ~0,05 %)

Module `kraken_futures.py`. Contrats : PF_XBTUSD, PF_SOLUSD, PF_XRPUSD (les paires spot sont converties automatiquement).
Levier x1 strict (taille ≤ marge disponible, préférence de levier max 1 envoyée à Kraken), long uniquement,
stop `stp` **reduceOnly** chez Kraken, remonté par `editorder` (pas d'instant sans stop).

Clé API : `KRAKEN_FUT_KEY` / `KRAKEN_FUT_SECRET` dans `live/.env`. Les variantes `KRAKEN_FUT_API_KEY`,
`KRAKEN_FUTURE_API_KEY`, `KRAKEN_FUTURES_API_KEY` (et `_SECRET`) sont acceptées avec un avertissement dans le log.
À défaut, la clé spot est essayée, mais Kraken Futures la refuse en général (`authenticationError`) :
il faut une clé créée dans l'interface Futures.

```bash
python3 breakout_bot.py --fut-check                       # contrats, prix, clé, marge, positions
python3 breakout_bot.py --fut-test-trade PF_XBTUSD        # VRAI trade minimal (~6 $) : achat, stop, remontée, clôture
python3 breakout_bot.py --exchange futures --mode paper   # paper futures
python3 breakout_bot.py --exchange futures --mode live    # réel
```

L'environnement de démo futures de Kraken (demo-futures.kraken.com) a été fermé le 14/07/2026 : les tests se font
en réel à la taille minimale.

## Levier (futures)

`--leverage N` (1 à 5, défaut 1) : marge isolée, levier max N fixé chez Kraken pour chaque contrat.
La taille reste calculée par la règle du risque (5 % du capital perdu si le stop est touché), mais elle
est plafonnée à capital × N au lieu de capital × 1, et à marge disponible × N. Backtest 4h 30/10 depuis
2018 : x3 multiplie environ par 2 à 5 le résultat de x1, perte max d'environ −40 % à −60 % ; au-delà de x3,
presque aucun gain. Service : BOT_ARGS="--exchange futures --tf 240 --entry 30 --exit 10 --leverage 3" ./install_service.sh

## Filtre de tendance EMA (21/11/2026)

`--trend-ema 200` : une cassure n'est achetée que si la clôture 4h est au-dessus de l'EMA 200 (4h).
Sinon le log affiche « cassure FILTRÉE ». Les shorts ont été testés et rejetés (perdants seuls, et
dégradent le résultat depuis 2023). Backtest 4h 30/10, risque 5 %, x3, frais 0,05 % (depuis 2018 / depuis 2023) :
sans filtre BTC ×44/×3,2, SOL ×6,5/×8,3, XRP ×24/×4,0 ; EMA 200 BTC ×63/×4,9, SOL ×7,2/×9,6, XRP ×23,5/×4,8,
perte max BTC −61 % → −41 %. Résultat stable entre EMA 150 et 200.
Service : BOT_ARGS="--exchange futures --tf 240 --entry 30 --exit 10 --leverage 3 --trend-ema 200" ./install_service.sh

## Rapport quotidien (mail)

`report_scheduler.py` lance `send_daily_report.py` chaque jour à 08:00 UTC (réglages SMTP dans `live/.env`).
Le rapport lit le journal le plus récent `run/bot_*live*.log` et le `state_*.json` correspondant, et signale
une **panne** (bloc 🚨 ALERTE et objet du mail « 🚨 PANNE ») si :
- des erreurs CRITICAL/ERROR suivent le dernier cycle réussi (ligne `Capital … | positions …`) ;
- le cycle annoncé (`prochain cycle …Z`) n'a pas eu lieu plus de `REPORT_SILENCE_GRACE_MIN` minutes (30) après l'heure prévue.
