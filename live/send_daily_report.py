#!/usr/bin/env python3
"""
Script d'envoi du rapport quotidien sur l'état du bot Kraken
À exécuter via cron ou scheduler
"""

import os
import sys
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime, timedelta, timezone
import json
import re
from pathlib import Path

# Ajouter le chemin du bot au PYTHONPATH
bot_dir = Path(__file__).parent
sys.path.insert(0, str(bot_dir))

# Charger les variables d'environnement depuis .env
def load_env():
    """Charge les variables d'environnement depuis .env (ignore commentaires et lignes sans '=')."""
    env_file = bot_dir / ".env"
    if env_file.exists():
        with open(env_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    os.environ[key.strip()] = value.strip().strip('"').strip("'")

load_env()

# Retard toléré après l'heure annoncée du prochain cycle avant de déclarer le bot muet
SILENCE_GRACE_MIN = int(os.getenv('REPORT_SILENCE_GRACE_MIN', '30'))

RE_TS = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}) (\w+)\s+(.*)$")
RE_NEXT = re.compile(r"prochain cycle (\d{4}-\d{2}-\d{2} \d{2}:\d{2})Z")


def analyze_log(lines, now_utc=None):
    """Analyse le journal du bot.

    Renvoie un dict : last_ok (horodatage du dernier cycle réussi, heure locale du log), capital_line,
    positions_line, next_cycle (datetime UTC annoncé), signals, criticals_since_ok (nombre de CRITICAL
    après le dernier cycle réussi), last_critical (message), alerts (liste de phrases)."""
    now_utc = now_utc or datetime.now(timezone.utc)
    info = dict(last_ok=None, capital_line=None, positions_line=None, next_cycle=None,
                signals=[], criticals_since_ok=0, last_critical=None, alerts=[])
    for raw in lines:
        m = RE_TS.match(raw.strip())
        if not m:
            continue
        ts, level, msg = m.groups()
        if level == "CRITICAL" or level == "ERROR":
            info["criticals_since_ok"] += 1
            info["last_critical"] = f"{ts} {level} {msg}"
        elif msg.startswith("Capital "):
            # « Capital 38.08 | positions : aucune » : fin d'un cycle réussi
            info["last_ok"] = ts
            cap, _, pos = msg.partition("|")
            info["capital_line"] = cap.strip()
            info["positions_line"] = pos.strip()
            info["criticals_since_ok"] = 0
            info["last_critical"] = None
        elif "prochain cycle" in msg:
            n = RE_NEXT.search(msg)
            if n:
                info["next_cycle"] = datetime.strptime(n.group(1), "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
        if "signal" in msg.lower() or "cassure" in msg.lower():
            if "pas de signal" not in msg:
                info["signals"].append(f"{ts} {msg}")

    if info["criticals_since_ok"]:
        info["alerts"].append(f"{info['criticals_since_ok']} erreur(s) CRITICAL/ERROR depuis le dernier cycle réussi "
                              f"({info['last_ok'] or 'aucun dans le journal'}). Dernière : {info['last_critical']}")
    if info["last_ok"] is None:
        info["alerts"].append("aucun cycle réussi trouvé dans le journal")
    nc = info["next_cycle"]
    if nc and now_utc > nc + timedelta(minutes=SILENCE_GRACE_MIN):
        late = int((now_utc - nc).total_seconds() // 60)
        info["alerts"].append(f"cycle prévu à {nc:%Y-%m-%d %H:%M}Z non effectué (retard {late} min) : "
                              "le bot est peut-être arrêté")
    return info


def read_state(log_file):
    """Capital et positions depuis state_<mode>.json correspondant au journal bot_<mode>.log."""
    mode = log_file.name[len("bot_"):-len(".log")]
    p = log_file.parent / f"state_{mode}.json"
    try:
        st = json.loads(p.read_text())
    except (OSError, ValueError):
        return None, None
    el = st.get("equity_log") or []
    capital = el[-1][1] if el else st.get("cash")
    return capital, list((st.get("positions") or {}).keys())


def generate_report():
    """Génère le rapport d'état du bot. Renvoie (texte, alertes)."""

    # Trouver le dernier fichier de log (bot_fut_live.log ou bot_live_*.log)
    run_dir = bot_dir / "run"
    log_files = list(run_dir.glob("bot_*_live*.log")) + list(run_dir.glob("bot_live*.log"))

    if not log_files:
        msg = "⚠️ Aucun log trouvé - le bot n'a peut-être pas encore démarré"
        return msg, [msg]

    # Prendre le fichier le plus récent
    log_file = max(set(log_files), key=lambda f: f.stat().st_mtime)
    print(f"📄 Lecture du fichier: {log_file.name}")

    with open(log_file, 'r', errors='replace') as f:
        lines = f.readlines()
    info = analyze_log(lines[-5000:])
    capital, positions = read_state(log_file)

    report = []
    report.append("=" * 50)
    report.append("📊 RAPPORT QUOTIDIEN - BOT TRADING KRAKEN")
    report.append("=" * 50)
    report.append(f"\n📅 Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    report.append(f"📄 Journal: {log_file.name}\n")

    if info["alerts"]:
        report.append("🚨 ALERTE")
        report.append("-" * 50)
        for a in info["alerts"]:
            report.append(f"  {a}")
        report.append("")

    report.append("✅ DERNIER CYCLE RÉUSSI")
    report.append("-" * 50)
    report.append(f"  {info['last_ok'] or 'aucun dans le journal'}")

    report.append("\n💰 CAPITAL")
    report.append("-" * 50)
    if capital is not None:
        report.append(f"  {capital:.2f} (state)")
    elif info["capital_line"]:
        report.append(f"  {info['capital_line']}")
    else:
        report.append("  Données non disponibles")

    report.append("\n📈 POSITIONS")
    report.append("-" * 50)
    if positions:
        for pos in positions:
            report.append(f"  {pos}")
    elif positions is not None:
        report.append("  Aucune position ouverte")
    else:
        report.append(f"  {info['positions_line'] or 'Données non disponibles'}")

    report.append("\n📊 SIGNAUX RÉCENTS")
    report.append("-" * 50)
    for sig in info["signals"][-5:]:
        report.append(f"  {sig}")
    if not info["signals"]:
        report.append("  Pas de signaux récents")

    report.append("\n⏱️  PROCHAIN CYCLE")
    report.append("-" * 50)
    nc = info["next_cycle"]
    report.append(f"  {nc:%Y-%m-%d %H:%M}Z" if nc else "  Données non disponibles")

    report.append("\n📝 LOGS RÉCENTS (5 dernières lignes)")
    report.append("-" * 50)
    for line in lines[-5:]:
        report.append(f"  {line.strip()}")

    report.append("\n" + "=" * 50)
    report.append("🚨 Rapport généré : BOT EN ANOMALIE" if info["alerts"] else "✅ Rapport généré : bot OK")
    report.append("=" * 50)

    return "\n".join(report), info["alerts"]


def send_to_logs(report):
    """Enregistre le rapport dans un fichier de logs dédié"""
    report_file = bot_dir / "run" / "daily_reports.log"

    with open(report_file, 'a') as f:
        f.write(f"\n\n{report}\n")

    print(f"✅ Rapport enregistré dans {report_file}")


def send_email(report, alerts=None):
    """Envoie le rapport par email via SMTP"""
    try:
        # Récupérer les paramètres SMTP depuis les variables d'environnement
        smtp_server = os.getenv('SMTP_SERVER')
        smtp_port = int(os.getenv('SMTP_PORT', '587'))
        smtp_email = os.getenv('SMTP_EMAIL')
        smtp_password = os.getenv('SMTP_PASSWORD')
        email_to = os.getenv('EMAIL_TO')

        if not all([smtp_server, smtp_email, smtp_password, email_to]):
            print("⚠️ Configuration SMTP incomplète - email non envoyé")
            return False

        # Créer le message
        msg = MIMEMultipart()
        msg['From'] = smtp_email
        msg['To'] = email_to
        day = datetime.now().strftime('%Y-%m-%d')
        if alerts:
            msg['Subject'] = f"🚨 PANNE Kraken Bot - {day} - {alerts[0][:80]}"
        else:
            msg['Subject'] = f"📊 Rapport Kraken Bot - {day}"

        # Ajouter le corps du message
        msg.attach(MIMEText(report, 'plain', 'utf-8'))

        # Se connecter au serveur SMTP et envoyer
        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(smtp_email, smtp_password)
            server.send_message(msg)

        print(f"✅ Email envoyé à {email_to}")
        return True

    except Exception as e:
        print(f"❌ Erreur lors de l'envoi de l'email: {e}")
        return False


def main():
    """Point d'entrée principal"""
    try:
        report, alerts = generate_report()
        print(report)

        # Enregistrer dans les logs
        send_to_logs(report)

        # Envoyer par email
        send_email(report, alerts)

    except Exception as e:
        print(f"❌ Erreur lors de la génération du rapport: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
