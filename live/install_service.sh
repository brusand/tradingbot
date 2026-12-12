#!/bin/bash
# Installe le bot breakout comme service macOS (LaunchAgent) :
#  - démarre automatiquement à l'ouverture de session (et donc au boot si la session s'ouvre automatiquement)
#  - redémarre tout seul s'il plante
#  - empêche la mise en veille du Mac tant qu'il tourne (caffeinate)
#
# Usage :
#   ./install_service.sh            installe live + paper
#   ./install_service.sh paper      installe seulement le paper
#   ./install_service.sh uninstall  arrête et supprime les services
#   ./install_service.sh status     état des services
#
# Python : live/venv/bin/python3 s'il existe (sinon python3 du terminal), forçable avec PYTHON=/chemin.
# Clés API : uniquement dans live/.env (voir .env.example) ; les variables du terminal sont ignorées au boot.
#
# Options du bot : variable BOT_ARGS, ex.
#   BOT_ARGS="--exchange futures --tf 240 --entry 30 --exit 10" ./install_service.sh
set -e
BOT_ARGS="${BOT_ARGS:-}"

DIR="$(cd "$(dirname "$0")" && pwd)"
AGENTS="$HOME/Library/LaunchAgents"
UID_N=$(id -u)
MODES="${1:-live paper}"

label() { echo "com.bruno.breakoutbot.$1"; }

if [ "$1" = "uninstall" ]; then
  for m in live paper; do
    L=$(label $m)
    launchctl bootout "gui/$UID_N/$L" 2>/dev/null && echo "arrêté : $L" || true
    rm -f "$AGENTS/$L.plist"
  done
  echo "services supprimés"
  exit 0
fi

if [ "$1" = "status" ]; then
  for m in live paper; do
    L=$(label $m)
    if launchctl print "gui/$UID_N/$L" >/dev/null 2>&1; then
      PID=$(launchctl print "gui/$UID_N/$L" | awk '/pid =/{print $3; exit}')
      echo "$L : actif (pid ${PID:-?})"
    else
      echo "$L : non installé"
    fi
  done
  exit 0
fi

for m in $MODES; do
  case "$m" in live|paper) ;; *) echo "mode inconnu : '$m' (attendu : live, paper, status, uninstall)"; exit 1;; esac
done

# Python à utiliser : le venv du bot (live/venv) s'il existe, sinon celui du terminal — surchargeable avec PYTHON=/chemin
if [ -z "$PYTHON" ] && [ -x "$DIR/venv/bin/python3" ]; then PY="$DIR/venv/bin/python3"
else PY="${PYTHON:-$(command -v python3 || command -v python)}"; fi
echo "python : $PY"
# certifi doit être utilisable pour de vrai (un certifi cassé ou masqué n'a pas de where() → plantage au démarrage)
if ! "$PY" -c "import ssl, certifi; ssl.create_default_context(cafile=certifi.where())" 2>/dev/null; then
  echo "ÉCHEC : certifi absent ou inutilisable avec $PY."
  echo "  → $PY -m pip install --upgrade certifi   (ou PYTHON=/chemin/vers/un/autre/python3 $0 ...)"
  exit 1
fi

# vérifie les clés avant d'installer le live, dans les mêmes conditions qu'au démarrage du Mac :
# launchd ne transmet pas les variables du terminal, seules comptent celles de live/.env (ou ../.env)
if [[ "$MODES" == *live* ]]; then
  if [[ "$BOT_ARGS" == *futures* ]]; then
    CHK="--fut-check"; NEED="KRAKEN_FUT_KEY KRAKEN_FUT_SECRET"
    VARIANTS='^[[:space:]]*KRAKEN_FUT(URES?)?(_API)?_(KEY|SECRET)[[:space:]]*='
  else
    CHK="--balance"; NEED="KRAKEN_API_KEY KRAKEN_API_SECRET"; VARIANTS=""
  fi
  ENVTXT=$(cat "$DIR/.env" "$DIR/../.env" 2>/dev/null || true)
  for k in $NEED; do
    if ! echo "$ENVTXT" | grep -qE "^[[:space:]]*$k[[:space:]]*=[[:space:]]*[^[:space:]]"; then
      echo "ATTENTION : $k absente de $DIR/.env : après un redémarrage du Mac, le service ne l'aura pas."
      if [ -n "$VARIANTS" ] && echo "$ENVTXT" | grep -qE "$VARIANTS"; then
        echo "  (une variante de nom a été trouvée et sera acceptée, mais préférer le nom $k)"
      fi
    fi
  done
  if ! OUT=$(env -i HOME="$HOME" PATH="/usr/bin:/bin:/usr/sbin:/sbin" "$PY" "$DIR/breakout_bot.py" $CHK 2>&1); then
    echo "$OUT" | tail -20
    echo "ÉCHEC du test des clés ($CHK, sans les variables du terminal) : service live non installé"
    exit 1
  fi
fi

mkdir -p "$AGENTS" "$DIR/run"
for m in $MODES; do
  L=$(label $m)
  P="$AGENTS/$L.plist"
  cat > "$P" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$L</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/bin/caffeinate</string>
    <string>-i</string>
    <string>$PY</string>
    <string>$DIR/breakout_bot.py</string>
    <string>--mode</string>
    <string>$m</string>
$(for x in $BOT_ARGS; do echo "    <string>$x</string>"; done)
  </array>
  <key>WorkingDirectory</key><string>$DIR</string>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ThrottleInterval</key><integer>60</integer>
  <key>StandardOutPath</key><string>$DIR/run/service_$m.out</string>
  <key>StandardErrorPath</key><string>$DIR/run/service_$m.err</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PYTHONUNBUFFERED</key><string>1</string>
  </dict>
</dict>
</plist>
EOF
  launchctl bootout "gui/$UID_N/$L" 2>/dev/null || true
  # bootout est asynchrone : un bootstrap trop rapide échoue avec « 5: Input/output error »
  ok=""
  for i in 1 2 3 4 5; do
    if launchctl bootstrap "gui/$UID_N" "$P" 2>/dev/null; then ok=1; break; fi
    sleep 2
  done
  if [ -z "$ok" ]; then
    echo "ÉCHEC du démarrage de $L (launchctl bootstrap). Réessayer : launchctl bootstrap gui/$UID_N $P"
    exit 1
  fi
  echo "installé et démarré : $L"
done
echo
echo "Options : ${BOT_ARGS:-(défaut)}"
echo "Suivi : ls -t $DIR/run/bot_*.log | head -2   puis tail -f <fichier>"
echo "État  : $0 status"
