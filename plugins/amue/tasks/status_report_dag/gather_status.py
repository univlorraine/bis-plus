"""Task de collecte de l'état système blue/green AMUE."""
import logging
from typing import Dict

from airflow.sdk import task

from common.application.admin_state_manager import AdminStateManager
from common.application.bluegreen.bluegreen_manager import BlueGreenManager

logger = logging.getLogger(__name__)


@task(task_id='gather_status')
def gather_status() -> Dict:
    """
    Rassemble l'état système courant, sans aucune écriture.

    Lit splus_admin.amue_state : schéma actif/inactif, verrou d'import en
    cours (avec détection d'un verrou potentiellement bloqué), dernier
    import global réussi, dernier point de départ delta (last_report_start).

    Returns:
        Dict avec active_schema, inactive_schema, lock_info (ou None si pas
        d'import en cours), last_successful_run, last_report_start.
    """
    manager = BlueGreenManager()
    admin_state = AdminStateManager()

    status = {
        'active_schema': manager.get_active_schema(),
        'inactive_schema': manager.get_inactive_schema(),
        'lock_info': manager.get_lock_info(),
        'last_successful_run': admin_state.get_last_successful_run(),
        'last_report_start': admin_state.get_last_report_start(),
    }

    logger.info(f"[STATUS_REPORT] État collecté : {status}")
    return status
