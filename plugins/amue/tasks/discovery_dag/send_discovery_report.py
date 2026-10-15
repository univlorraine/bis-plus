"""Task de rapport de la découverte de tables AMUE."""
import logging
from typing import Dict, List

from airflow.sdk import task

from amue.infrastructure.notifications.notifier import NotificationService

logger = logging.getLogger(__name__)


@task(task_id='send_discovery_report')
def send_discovery_report(discovery: Dict[str, List[str]], added: List[str], unknown: List[str], setup_triggered: bool) -> Dict:
    """
    Envoie un rapport de la découverte/enregistrement de tables par email.

    Args:
        discovery: Résultat de discover_tables()
        added: Tables effectivement enregistrées (result["added"] de register_tables())
        unknown: Noms demandés mais non trouvés (result["unknown"] de register_tables()) —
            typo, déjà enregistrés, ou absents du statut API. Auparavant seulement loggés
            en warning par register_tables(), jamais remontés à l'opérateur.
        setup_triggered: Résultat de trigger_setup_if_needed()

    Returns:
        {"sent": bool, "available": int, "new": int, "added": int, "unknown": int}
    """
    available = discovery.get('available', [])
    new = discovery.get('new', [])
    not_selected = [t for t in new if t not in added]

    logger.info("[DISCOVERY_REPORT] Résumé de la découverte AMUE:")
    logger.info(f"  - Tables exposées par l'API : {len(available)}")
    logger.info(f"  - Nouvelles (non enregistrées avant ce run) : {len(new)} {new}")
    logger.info(f"  - Enregistrées dans ce run : {len(added)} {added}")
    if unknown:
        logger.info(f"  - Ignorées (typo/déjà enregistrées/absentes de l'API) : {len(unknown)} {unknown}")
    if not_selected:
        logger.info(f"  - Toujours en attente de sélection : {len(not_selected)} {not_selected}")
    logger.info(f"  - amue_table_setup déclenché : {setup_triggered}")

    try:
        service = NotificationService()
        service.notify_discovery_success({
            'dag_id': 'amue_table_discovery',
            'available': len(available),
            'new': len(new),
            'added': added,
            'unknown': unknown,
            'setup_triggered': setup_triggered,
        })
        sent = True
    except Exception as e:
        logger.warning(f"[DISCOVERY_REPORT] Envoi rapport échoué (non bloquant) : {e}")
        sent = False

    return {
        'sent': sent,
        'available': len(available),
        'new': len(new),
        'added': len(added),
        'unknown': len(unknown),
        'setup_triggered': setup_triggered,
    }
