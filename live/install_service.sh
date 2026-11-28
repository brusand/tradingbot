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

# Python à utiliser : celui du terminal courant (doit avoir certifi) — surchargeable avec PYTHON=/chemin
PY="${PYTHON:-$(command -v python3 || command -v python)}"
if ! "$PY" -c "import certifi" 2>/dev/null; then
  ALT="$(command -v python)"
  if [ -n "$ALT" ] && "$ALT" -c "import certifi" 2>/dev/null; then PY="$ALT"; else
    echo "ATTENTION : $PY n'a pas certifi (erreurs SSL probables). Lancer : $PY -m pip install certifi"; fi
fi
echo "python : $PY"

# vérifie les clés avant d'installer le live
if [[ "$MODES" == *live* ]]; then
  if [[ "$BOT_ARGS" == *futures* ]]; then CHK="--fut-check"; else CHK="--balance"; fi
  "$PY" "$DIR/breakout_bot.py" $CHK >/dev/null || { echo "ÉCHEC du test des clés ($CHK) : service live non installé"; exit 1; }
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
  launchctl bootstrap "gui/$UID_N" "$P"
  echo "installé et démarré : $L"
done
echo
echo "Options : ${BOT_ARGS:-(défaut)}"
echo "Suivi : ls -t $DIR/run/bot_*.log | head -2   puis tail -f <fichier>"
echo "État  : $0 status"
