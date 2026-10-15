"""Task d'envoi du rapport d'action de gestion de table."""
import logging
from typing import Dict

from airflow.sdk import task

from amue.infrastructure.notifications.notifier import NotificationService

logger = logging.getLogger(__name__)


@task(task_id='send_table_manage_report', multiple_outputs=False)
def send_table_manage_report(result: Dict) -> Dict:
    """
    Envoie un rapport de l'action de gestion de table par email.

    Args:
        result: Résultat de apply_table_action() — {"table", "action", "detail"}

    Returns:
        {"sent": bool}
    """
    logger.info(f"[TABLE_MANAGE_REPORT] {result}")

    try:
        service = NotificationService()
        service.notify_table_manage_success({
            'dag_id': 'amue_table_manage',
            **result,
        })
        return {"sent": True}
    except Exception as e:
        logger.warning(f"[TABLE_MANAGE_REPORT] Envoi rapport échoué (non bloquant) : {e}")
        return {"sent": False, "error": str(e)}
