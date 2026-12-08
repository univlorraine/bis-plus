"""Task de validation (dry-run) des vues custom."""
import logging
from typing import Dict

from airflow.sdk import task

from common.application.bluegreen.view_switcher import ViewSwitcher

logger = logging.getLogger(__name__)


@task(task_id='validate_custom_views', multiple_outputs=False)
def validate_custom_views(schema_info: Dict) -> Dict:
    """
    Compile (dry-run, rien n'est appliqué) toutes les vues custom contre le
    schéma actif, pour détecter les erreurs de syntaxe/colonnes/tables
    manquantes avant qu'elles ne cassent un switch blue/green.

    Args:
        schema_info: Résultat de detect_active_schema()

    Returns:
        {"ok": int, "ko": int, "target_schema": str, "files_processed": List[str],
         "files_failed": List[Dict]} — voir ViewSwitcher.validate_custom_views()
    """
    active_schema = schema_info['active_schema']
    logger.info(f"[VALIDATE_VIEWS] Validation des vues custom (dry-run) → {active_schema}")

    switcher = ViewSwitcher()
    result = switcher.validate_custom_views(active_schema)

    logger.info(
        f"[VALIDATE_VIEWS] Terminé : {result['ok']} OK, {result['ko']} en échec "
        f"(schéma cible : {active_schema})"
    )
    for failure in result.get('files_failed', []):
        logger.error(
            f"[VALIDATE_VIEWS] KO — {failure['filename']} : {failure['error']}"
        )

    return result
