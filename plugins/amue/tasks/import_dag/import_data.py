"""Task d'import des données depuis l'API vers PostgreSQL."""
import json
import logging
from datetime import timedelta
from typing import Dict

from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import task
from psycopg2 import sql

from amue.domain.exceptions import AMUEDataError
from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook
from amue.application.pipeline.data_importer import AMUEDataImporter
from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr
from common.infrastructure.database.hooks import resolve_postgres_hook
from common.infrastructure.observability.logging_context import set_correlation_id

logger = logging.getLogger(__name__)

_COLUMNS_SQL = """
    SELECT column_name
    FROM information_schema.columns
    WHERE table_schema = %s
      AND table_name = %s
      AND column_name NOT IN ('_source', '_imported_at')
    ORDER BY ordinal_position
"""


@task(
    task_id='import_data',
    retries=2,
    retry_delay=timedelta(seconds=30),
    multiple_outputs=False,
)
def import_data(table_info: Dict) -> Dict:
    """
    Importe les données d'une table depuis l'API vers PostgreSQL.

    Récupère les colonnes depuis information_schema puis importe via l'API.

    Stratégie d'import :
        - Si clé primaire définie : UPSERT (INSERT ON CONFLICT UPDATE)
        - Sinon : INSERT simple (truncate + insert)

    Args:
        table_info: Configuration de la table (format check_setup_status())

    Returns:
        Résultat de l'import avec status, rows_imported, etc.
    """
    table_name = table_info.get('table_name', 'unknown').lower()
    target_schema = table_info.get('target_schema')
    primary_keys_str = table_info.get('primary_key', '')

    # Propage le correlation_id par table pour le tracing granulaire
    set_correlation_id(f"import-{table_name[:12]}")

    # Purge optionnelle : TRUNCATE si la table figure dans amue_tables_to_purge
    raw_purge = VarMgr.get('amue_tables_to_purge', default='[]') or '[]'
    tables_to_purge = {t.strip().lower() for t in json.loads(raw_purge) if t.strip()}
    if table_name in tables_to_purge:
        schema = target_schema or 'splus'
        hook = resolve_postgres_hook(target_schema=target_schema)
        truncate_sql = sql.SQL("TRUNCATE TABLE {}.{}").format(
            sql.Identifier(schema), sql.Identifier(table_name)
        )
        # Exécution via curseur : DBApiHook.run() traite tout argument non-str comme
        # une liste de statements et itère dessus. Un Composed implémente __iter__,
        # donc run() n'exécuterait que son premier fragment ('TRUNCATE TABLE ' seul),
        # d'où « syntax error at end of input » (incident AGR_USERS / UST12).
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(truncate_sql)
            conn.commit()
        finally:
            conn.close()
        logger.info(f"[IMPORT] {table_name}: purgée avant import (amue_tables_to_purge)")

    hook = resolve_postgres_hook(target_schema=target_schema)
    schema = target_schema or 'splus'
    rows = hook.get_records(_COLUMNS_SQL, parameters=(schema, table_name))
    if not rows:
        raise Exception(
            f"Aucune colonne trouvée pour {schema}.{table_name} — "
            f"la table a-t-elle été initialisée par amue_table_setup ?"
        )
    columns = [row[0] for row in rows]
    logger.info(f"[IMPORT] {table_name}: {len(columns)} colonne(s) récupérées depuis information_schema")

    api_hook = AMUEAPIHook()
    importer = AMUEDataImporter(api_hook, target_schema=target_schema)

    primary_keys = [pk.strip() for pk in primary_keys_str.split(',') if pk.strip()]

    try:
        result = importer.import_table(
            table_name=table_name,
            columns=columns,
            primary_keys=primary_keys,
            import_config=table_info,
        )
    except AMUEDataError as e:
        # Doublon dans les données API : inutile de réessayer, les données source ne changent pas.
        # AirflowFailException court-circuite les retries configurés sur cette tâche.
        raise AirflowFailException(str(e)) from e

    result['target_schema'] = target_schema
    return result
