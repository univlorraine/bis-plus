"""Task d'envoi du rapport de validation des vues custom."""
import logging
from typing import Dict

from airflow.sdk import task

from amue.infrastructure.notifications.notifier import NotificationService

logger = logging.getLogger(__name__)


@task(task_id='send_validation_report', multiple_outputs=False)
def send_validation_report(validation_result: Dict) -> Dict:
    """
    Envoie le rapport de validation des vues custom par email, aux
    destinataires de la variable Airflow `amue_validate_views_recipients`.

    Args:
        validation_result: Résultat de validate_custom_views()

    Returns:
        {"sent": bool, "ok": int, "ko": int}
    """
    ok = validation_result.get('ok', 0)
    ko = validation_result.get('ko', 0)
    target = validation_result.get('target_schema', '?')

    logger.info(f"[VALIDATE_VIEWS] Rapport : {ok} vues OK, {ko} en échec → {target}")

    try:
        service = NotificationService()
        service.notify_custom_views_validation({
            'dag_id': 'amue_validate_views',
            'target_schema': target,
            'ok': ok,
            'ko': ko,
            'files_processed': validation_result.get('files_processed', []),
            'files_failed': validation_result.get('files_failed', []),
        })
        return {"sent": True, "ok": ok, "ko": ko}
    except Exception as e:
        logger.warning(f"[VALIDATE_VIEWS] Envoi rapport échoué (non bloquant) : {e}")
        return {"sent": False, "error": str(e)}
