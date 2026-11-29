#!/usr/bin/env python3
"""
Scheduler indépendant pour le bot de trading Kraken
Envoie automatiquement un rapport quotidien à 8h
Inspiré de l'architecture gsgui mais indépendant
"""

import logging
import subprocess
from datetime import datetime
from pathlib import Path
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.jobstores.memory import MemoryJobStore
from apscheduler.executors.pool import ThreadPoolExecutor

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('/Users/bruno/tradingbot/live/run/scheduler.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class TradingBotScheduler:
    """
    Scheduler pour le bot de trading
    Gère l'envoi automatique des rapports quotidiens
    """

    def __init__(self):
        self.bot_dir = Path("/Users/bruno/tradingbot/live")
        self.report_script = self.bot_dir / "send_daily_report.py"
        self.venv_python = self.bot_dir / "venv" / "bin" / "python3"

        # Configuration APScheduler
        jobstores = {
            'default': MemoryJobStore()
        }
        executors = {
            'default': ThreadPoolExecutor(1)
        }
        job_defaults = {
            'coalesce': True,
            'max_instances': 1,
            'misfire_grace_time': 60  # 1 minute de tolérance
        }

        self.scheduler = BlockingScheduler(
            jobstores=jobstores,
            executors=executors,
            job_defaults=job_defaults,
            timezone='UTC'
        )

        logger.info("📊 TradingBotScheduler initialized")

    def start(self):
        """Démarre le scheduler"""
        # Ajouter les jobs AVANT de démarrer le scheduler
        logger.info("📋 Adding jobs...")

        # Ajouter le job de rapport quotidien à 8h
        self.scheduler.add_job(
            func=self.send_daily_report,
            trigger='cron',
            hour=8,
            minute=0,
            id='daily_report',
            name='Daily Kraken Report',
            replace_existing=True
        )
        logger.info("✅ Daily report job scheduled for 08:00 UTC")

        # Ajouter un job de test toutes les heures pour vérifier que le scheduler fonctionne
        self.scheduler.add_job(
            func=self.heartbeat,
            trigger='cron',
            minute=0,
            id='heartbeat',
            name='Scheduler Heartbeat',
            replace_existing=True
        )
        logger.info("✅ Heartbeat job scheduled (every hour)")

        # Démarrer le scheduler (bloquant avec BlockingScheduler)
        logger.info("🚀 Starting scheduler...")
        self.print_jobs()
        self.scheduler.start()  # Bloque ici

    def send_daily_report(self):
        """
        Génère et envoie le rapport quotidien
        """
        try:
            logger.info("📊 Generating daily Kraken report...")

            # Vérifier que le script existe
            if not self.report_script.exists():
                logger.error(f"❌ Report script not found: {self.report_script}")
                return

            # Vérifier que le venv python existe
            if not self.venv_python.exists():
                logger.error(f"❌ Venv python not found: {self.venv_python}")
                return

            # Exécuter le script de rapport
            result = subprocess.run(
                [str(self.venv_python), str(self.report_script)],
                cwd=str(self.bot_dir),
                capture_output=True,
                text=True,
                timeout=60
            )

            if result.returncode == 0:
                logger.info("✅ Daily report sent successfully")
                if result.stdout:
                    # Logger juste un résumé, pas tout le rapport
                    lines = result.stdout.split('\n')
                    for line in lines[:5]:  # Premières lignes
                        logger.info(f"  {line}")
                    logger.info("  ... (see daily_reports.log for full report)")
            else:
                logger.error(f"❌ Daily report failed with code {result.returncode}")
                if result.stderr:
                    logger.error(f"Error: {result.stderr}")

        except subprocess.TimeoutExpired:
            logger.error("❌ Daily report timed out after 60s")
        except Exception as e:
            logger.error(f"❌ Error sending daily report: {e}")

    def heartbeat(self):
        """Job de heartbeat pour vérifier que le scheduler fonctionne"""
        logger.info(f"💓 Scheduler heartbeat - {datetime.now().isoformat()}")

    def print_jobs(self):
        """Affiche les jobs programmés"""
        logger.info("📋 Scheduled jobs:")
        for job in self.scheduler.get_jobs():
            logger.info(f"  - {job.name} (ID: {job.id})")
            if hasattr(job, 'next_run_time') and job.next_run_time:
                logger.info(f"    Next run: {job.next_run_time}")
            else:
                logger.info(f"    Trigger: {job.trigger}")

def main():
    """Point d'entrée principal"""
    logger.info("=" * 60)
    logger.info("🤖 Trading Bot Report Scheduler")
    logger.info("=" * 60)

    try:
        scheduler = TradingBotScheduler()
        logger.info("🔄 Scheduler running... Press Ctrl+C to exit")
        scheduler.start()  # Bloque ici jusqu'à interruption
    except (KeyboardInterrupt, SystemExit):
        logger.info("⏹️  Scheduler stopped")
        scheduler.scheduler.shutdown()


if __name__ == "__main__":
    main()
