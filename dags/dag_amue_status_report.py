"""
DAG de rapport d'état système AMUE (à la demande)

================================================================================
RÔLE
================================================================================

Avant ce DAG, connaître l'état réel du système (schéma actif, import en
cours ?, dernier import réussi, dernier point de départ delta) nécessitait
une requête SQL manuelle via `./manage.sh db-shell` contre
splus_admin.amue_state — alors que l'exploitation n'est pas censée écrire
de SQL (cf. docs/OPERATIONS.md §2.4).

Ce DAG lit cet état et envoie un rapport par email, sur le même principe
que les autres DAGs utilitaires (déclencher depuis l'UI Airflow → recevoir
un rapport), sans qu'aucune donnée ne soit modifiée.

================================================================================
WORKFLOW
================================================================================

    gather_status()        — lecture seule de splus_admin.amue_state
        ↓
    send_status_report(status)

================================================================================
DÉCLENCHEMENT
================================================================================

Ce DAG est manuel uniquement (schedule=None), sans paramètre.
Déclencher via l'interface Airflow ou :
    airflow dags trigger amue_status_report

================================================================================
"""
from airflow.sdk import dag

from amue.infrastructure.notifications import send_failure_notification
from amue.tasks.status_report_dag import gather_status, send_status_report
from common.dags import DEFAULT_START_DATE, standard_default_args


@dag(
    dag_id='amue_status_report',
    description="Rapport par email de l'état système AMUE (lecture seule)",

    # Déclenchement manuel uniquement
    schedule=None,
    start_date=DEFAULT_START_DATE,
    catchup=False,
    max_active_runs=1,

    tags=['amue', 'bluegreen', 'status'],

    on_failure_callback=send_failure_notification,

    default_args=standard_default_args(),
)
def amue_status_report():
    """
    Workflow :
        status = gather_status()
                    ↓
        send_status_report(status)
    """
    status = gather_status()
    send_status_report(status)


amue_status_report_dag = amue_status_report()
