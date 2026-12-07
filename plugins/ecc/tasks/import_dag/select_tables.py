# ecc/tasks/import_dag/select_tables.py
"""Task de sélection des tables ECC depuis splus_admin.amue_tables (colonne ecc_query)."""
import logging
from typing import List, Dict

from airflow.sdk import task, get_current_context

from common.application.bluegreen.bluegreen_manager import BlueGreenManager
from common.infrastructure.database.hooks import create_postgres_hook
from common.infrastructure.observability.logging_context import set_correlation_id
from ecc.infrastructure.config.settings import ECCDefaults

logger = logging.getLogger(__name__)


@task(task_id='select_ecc_tables')
def select_tables() -> List[Dict]:
    """
    Lit la liste des tables ECC activées depuis splus_admin.amue_tables.

    Sélectionne les lignes dont ecc_query est non-NULL et non-vide.
    Détermine le schéma actif et le schéma inactif via BlueGreenManager.
    ECC importe dans le schéma inactif uniquement. Sur succès, la tâche
    sync_ecc_to_active copie les données vers l'actif.

    Returns:
        Liste de dicts par table × schéma :
        {
            'table_name': str,
            'ecc_query': str,
            'primary_keys': List[str],
            'target_schema': str,       ← schéma actif ou inactif
            'source': str,
            'protected_source': str
        }
    """
    try:
        context = get_current_context()
        run_id = context["dag_run"].run_id if context.get("dag_run") else "unknown"
    except Exception as e:
        logger.debug(f"[ECC] run_id non disponible dans le contexte: {e}")
        run_id = "unknown"
    set_correlation_id(run_id)

    manager = BlueGreenManager()
    active = manager.get_active_schema()

    inactive_canonical = manager.get_target_schema()
    inactive_offline = inactive_canonical + BlueGreenManager.OFFLINE_SUFFIX

    if manager.schema_exists(inactive_canonical):
        inactive = inactive_canonical
    elif manager.schema_exists(inactive_offline):
        inactive = inactive_offline
    else:
        inactive = None  # premier lancement

    if inactive:
        schemas = [inactive]
        logger.info(f"[ECC] Import dans le schéma inactif uniquement: {inactive}")
    else:
        # Premier lancement : pas encore d'inactif → écrire dans les schémas disponibles
        schemas = [s for s in [active, inactive] if s]
        logger.warning(f"[ECC] Premier lancement ECC (pas d'inactif) - import dans: {schemas}")

    pg_hook = create_postgres_hook(schema='splus_admin')
    rows = pg_hook.get_records(
        """
        SELECT table_name, ecc_query, primary_key
        FROM splus_admin.amue_tables
        WHERE enabled = TRUE
          AND ecc_query IS NOT NULL
          AND ecc_query != ''
        ORDER BY table_name
        """
    )

    if not rows:
        logger.warning("[ECC] Aucune table ECC activée dans splus_admin.amue_tables (ecc_query non-NULL)")
        return []

    result = []
    for schema in schemas:
        for table_name, ecc_query, primary_key in rows:
            pk_list = [pk.strip() for pk in primary_key.split(',') if pk.strip()]
            result.append({
                'table_name': table_name,
                'ecc_query': ecc_query,
                'primary_keys': pk_list,
                'target_schema': schema,
                'source': ECCDefaults.SOURCE_NAME,
                'protected_source': ECCDefaults.PROTECTED_SOURCE,
            })
            logger.debug(f"[ECC] Table sélectionnée: {table_name} → {schema} (PKs: {pk_list})")

    logger.info(f"[ECC] {len(result)} entrée(s) ({len(rows)} table(s) × {len(schemas)} schéma(s))")
    return result
