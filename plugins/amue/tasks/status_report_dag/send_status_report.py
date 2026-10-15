"""Task d'envoi du rapport d'état système à la demande."""
import logging
from typing import Dict

from airflow.sdk import task

from amue.infrastructure.notifications.notifier import NotificationService

logger = logging.getLogger(__name__)


@task(task_id='send_status_report', multiple_outputs=False)
def send_status_report(status: Dict) -> Dict:
    """
    Envoie le rapport d'état système collecté par gather_status() par email.

    Args:
        status: Résultat de gather_status()

    Returns:
        {"sent": bool}
    """
    logger.info(f"[STATUS_REPORT] Envoi du rapport : {status}")

    try:
        service = NotificationService()
        service.notify_status_report({
            'dag_id': 'amue_status_report',
            **status,
        })
        return {"sent": True}
    except Exception as e:
        logger.warning(f"[STATUS_REPORT] Envoi rapport échoué (non bloquant) : {e}")
        return {"sent": False, "error": str(e)}
