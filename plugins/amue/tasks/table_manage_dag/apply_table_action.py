"""Task d'application d'une action de gestion sur une table AMUE."""
import json
import logging
from typing import Dict, List

from airflow.sdk import task

from common.application.table_config_manager import TableConfigManager
from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr

logger = logging.getLogger(__name__)

PURGE_VARIABLE = 'amue_tables_to_purge'


def _toggle_purge(table_name: str, add: bool) -> List[str]:
    """
    Ajoute ou retire table_name de la variable Airflow amue_tables_to_purge (idempotent).

    N'exige pas que la table existe déjà dans amue_tables : même sémantique que
    ./manage.sh var-set amue_tables_to_purge, qui ne fait ce lien qu'à l'exécution
    de l'import, pas à l'écriture de la variable.
    """
    raw = VarMgr.get(PURGE_VARIABLE, default='[]')
    try:
        current = json.loads(raw) if raw else []
    except (TypeError, ValueError):
        logger.warning(f"[TABLE_MANAGE] {PURGE_VARIABLE} illisible ({raw!r}), repart de zéro")
        current = []

    names = {t.strip().upper() for t in current if t and t.strip()}
    if add:
        names.add(table_name)
    else:
        names.discard(table_name)

    new_list = sorted(names)
    VarMgr.set(PURGE_VARIABLE, new_list)
    return new_list


@task(task_id='apply_table_action')
def apply_table_action(**context) -> Dict:
    """
    Applique l'action demandée sur la table sélectionnée.

    Params Airflow consommés (context['params']) :
        table              : nom de la table (liste dynamique depuis amue_tables)
        action             : remove | enable | disable | purge_on | purge_off | configure
        confirm_table_name : requis, doit correspondre exactement à `table` si action=remove
        advanced_primary_key, advanced_delta_column, advanced_ecc_query :
            pris en compte seulement si action=configure ; vide = champ non modifié

    Returns:
        {"table": str, "action": str, "detail": str}

    Raises:
        ValueError: action=remove sans confirmation exacte, ou action inconnue
        RuntimeError: la table n'existe plus dans splus_admin.amue_tables (ex: retirée
            entre le rendu du formulaire et la soumission)
    """
    params = context['params']
    table = (params.get('table') or '').strip().upper()
    action = params.get('action')

    if not table:
        raise ValueError("Aucune table sélectionnée.")

    if action == 'remove':
        confirm = (params.get('confirm_table_name') or '').strip().upper()
        if confirm != table:
            raise ValueError(
                f"Confirmation invalide : 'confirm_table_name' doit être exactement '{table}' "
                f"(reçu : {confirm or '(vide)'!r}). Aucune modification effectuée."
            )

    manager = TableConfigManager()

    if action == 'remove':
        if not manager.remove_table(table):
            raise RuntimeError(f"Table '{table}' introuvable dans amue_tables (déjà retirée ?).")
        detail = "retirée du suivi (dé-suivi uniquement, données non supprimées)"

    elif action == 'enable':
        if not manager.set_enabled(table, True):
            raise RuntimeError(f"Table '{table}' introuvable dans amue_tables.")
        detail = "activée"

    elif action == 'disable':
        if not manager.set_enabled(table, False):
            raise RuntimeError(f"Table '{table}' introuvable dans amue_tables.")
        detail = "désactivée"

    elif action == 'purge_on':
        new_list = _toggle_purge(table, add=True)
        detail = f"ajoutée à {PURGE_VARIABLE} ({len(new_list)} table(s) au total)"

    elif action == 'purge_off':
        new_list = _toggle_purge(table, add=False)
        detail = f"retirée de {PURGE_VARIABLE} ({len(new_list)} table(s) au total)"

    elif action == 'configure':
        primary_key = (params.get('advanced_primary_key') or '').strip() or None
        delta = (params.get('advanced_delta_column') or '').strip() or None
        ecc_query = (params.get('advanced_ecc_query') or '').strip() or None
        if not manager.save_advanced_config(table, primary_key=primary_key, delta=delta, ecc_query=ecc_query):
            raise RuntimeError(f"Table '{table}' introuvable dans amue_tables.")
        detail = "config avancée mise à jour"

    else:
        raise ValueError(f"Action inconnue : {action!r}")

    logger.info(f"[TABLE_MANAGE] {table} / {action} : {detail}")
    return {"table": table, "action": action, "detail": detail}
