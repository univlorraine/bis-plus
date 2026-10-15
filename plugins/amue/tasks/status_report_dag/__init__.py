"""Tasks pour le DAG de rapport d'état système AMUE (à la demande)."""
from amue.tasks.status_report_dag.gather_status import gather_status
from amue.tasks.status_report_dag.send_status_report import send_status_report

__all__ = ['gather_status', 'send_status_report']
