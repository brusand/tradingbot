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
from datetime import datetime
from pathlib import Path

# Ajouter le chemin du bot au PYTHONPATH
bot_dir = Path(__file__).parent
sys.path.insert(0, str(bot_dir))

# Charger les variables d'environnement depuis .env
def load_env():
    """Charge les variables d'environnement depuis .env"""
    env_file = bot_dir / ".env"
    if env_file.exists():
        with open(env_file, 'r') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#'):
                    key, value = line.split('=', 1)
                    os.environ[key] = value

load_env()

def generate_report():
    """Génère le rapport d'état du bot"""

    # Trouver le dernier fichier de log (bot_fut_live.log ou bot_live_*.log)
    run_dir = bot_dir / "run"
    log_files = list(run_dir.glob("bot_*_live*.log"))

    if not log_files:
        return "⚠️ Aucun log trouvé - le bot n'a peut-être pas encore démarré"

    # Prendre le fichier le plus récent
    log_file = max(log_files, key=lambda f: f.stat().st_mtime)
    print(f"📄 Lecture du fichier: {log_file.name}")

    # Lire les dernières lignes du log
    with open(log_file, 'r') as f:
        lines = f.readlines()
        last_lines = lines[-20:] if len(lines) > 20 else lines

    # Parser les informations importantes
    report = []
    report.append("=" * 50)
    report.append("📊 RAPPORT QUOTIDIEN - BOT TRADING KRAKEN")
    report.append("=" * 50)
    report.append(f"\n📅 Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")

    # Analyser les logs
    capital = None
    positions = []
    next_cycle = None
    signals = []

    for line in last_lines:
        if "Capital" in line and "|" in line:
            # Extraire le capital
            parts = line.split("|")
            for part in parts:
                if "Capital" in part:
                    capital = part.strip()

        if "positions :" in line:
            # Extraire les positions
            if "aucune" in line.lower():
                positions = ["Aucune position ouverte"]
            else:
                # Parser les positions si présentes
                pass

        if "prochain cycle" in line:
            # Extraire l'heure du prochain cycle
            if "dans" in line:
                parts = line.split("dans")
                if len(parts) > 1:
                    next_cycle = parts[1].strip().rstrip(")")

        if "signal" in line or "canal" in line:
            signals.append(line.strip().split(" ", 3)[-1])  # Garder seulement le message

    # Construire le rapport
    report.append("💰 CAPITAL")
    report.append("-" * 50)
    if capital:
        report.append(f"  {capital}")
    else:
        report.append("  Données non disponibles")

    report.append("\n📈 POSITIONS")
    report.append("-" * 50)
    for pos in positions:
        report.append(f"  {pos}")
    if not positions:
        report.append("  Aucune position")

    report.append("\n📊 SIGNAUX RÉCENTS")
    report.append("-" * 50)
    for sig in signals[-5:]:  # Derniers 5 signaux
        report.append(f"  {sig}")
    if not signals:
        report.append("  Pas de signaux récents")

    report.append("\n⏱️  PROCHAIN CYCLE")
    report.append("-" * 50)
    if next_cycle:
        report.append(f"  Dans {next_cycle}")
    else:
        report.append("  Données non disponibles")

    report.append("\n📝 LOGS RÉCENTS (5 dernières lignes)")
    report.append("-" * 50)
    for line in last_lines[-5:]:
        report.append(f"  {line.strip()}")

    report.append("\n" + "=" * 50)
    report.append("✅ Rapport généré avec succès")
    report.append("=" * 50)

    return "\n".join(report)


def send_to_logs(report):
    """Enregistre le rapport dans un fichier de logs dédié"""
    report_file = bot_dir / "run" / "daily_reports.log"

    with open(report_file, 'a') as f:
        f.write(f"\n\n{report}\n")

    print(f"✅ Rapport enregistré dans {report_file}")


def send_email(report):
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
        msg['Subject'] = f"📊 Rapport Kraken Bot - {datetime.now().strftime('%Y-%m-%d')}"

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
        report = generate_report()
        print(report)

        # Enregistrer dans les logs
        send_to_logs(report)

        # Envoyer par email
        send_email(report)

    except Exception as e:
        print(f"❌ Erreur lors de la génération du rapport: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
