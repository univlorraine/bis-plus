"""Tasks pour le DAG de gestion des tables AMUE (retrait, activation, purge, config avancée)."""
from amue.tasks.table_manage_dag.apply_table_action import apply_table_action
from amue.tasks.table_manage_dag.send_table_manage_report import send_table_manage_report

__all__ = ['apply_table_action', 'send_table_manage_report']
