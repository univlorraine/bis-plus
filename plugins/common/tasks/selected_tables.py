# common/tasks/selected_tables.py
"""Garde-fou partagé pour dag_run.conf['selected_tables'] (DAGs de correction AMUE/ECC)."""
from typing import List

from airflow.exceptions import AirflowException
from airflow.sdk import get_current_context


def require_selected_tables() -> List[str]:
    """
    Lit dag_run.conf['selected_tables'] du run courant (obligatoire pour un
    déclenchement manuel via 'Trigger DAG w/ config').

    Returns:
        Liste des noms de tables sélectionnées, telle que soumise dans le formulaire.

    Raises:
        AirflowException: si la liste est vide ou absente.
    """
    context = get_current_context()
    dag_run = context.get('dag_run')
    selected_tables = list((dag_run.conf or {}).get('selected_tables', [])) if dag_run else []

    if not selected_tables:
        raise AirflowException(
            "[CORRECTION] selected_tables est requis. "
            "Déclenchez via 'Trigger DAG w/ config' et sélectionnez les tables cibles."
        )
    return selected_tables
