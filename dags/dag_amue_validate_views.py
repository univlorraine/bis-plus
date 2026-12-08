"""
DAG de validation des vues custom blue/green AMUE (dry-run).

================================================================================
RÔLE
================================================================================

Compile chaque vue custom (scripts/sql/custom_views/*.sql) contre le schéma
actuellement actif (splus_blue ou splus_green), sans rien appliquer : chaque
fichier est exécuté puis systématiquement rollback, même en cas de succès.

Mêmes contrôles que `amue_refresh_views` (règle "pas de vue-de-vue" puis
exécution réelle du SQL pour détecter les erreurs de syntaxe/colonnes/tables
manquantes), mais sans toucher au schéma `splus` — utile pour vérifier un
nouveau fichier ou une modification avant de la committer, ou en vérification
périodique indépendante d'un switch blue/green.

Les logs du DAG listent chaque vue en échec avec le détail de l'erreur
rencontrée (cf. task `validate_custom_views`). Un rapport récapitulatif est
en plus envoyé par email aux destinataires de la variable Airflow
`amue_validate_views_recipients` (distincte de `amue_report_recipients`).

WORKFLOW :
    detect_active_schema()    — détermine splus_blue ou splus_green
        ↓
    validate_custom_views()   — compile tous les .sql du répertoire (dry-run)
        ↓
    send_validation_report()  — envoie le rapport par email

================================================================================
DÉCLENCHEMENT
================================================================================

Ce DAG est manuel uniquement (schedule=None).
Déclencher via l'interface Airflow, ou :
    airflow dags trigger amue_validate_views

Équivalent en ligne de commande (même logique de validation, sans email) :
    ./manage.sh validate-custom-views

================================================================================
"""
from airflow.sdk import dag

from amue.infrastructure.notifications import send_failure_notification
from amue.tasks.validate_views_dag import (
    detect_active_schema,
    validate_custom_views,
    send_validation_report,
)
from common.dags import DEFAULT_START_DATE, standard_default_args


@dag(
    dag_id='amue_validate_views',
    description='Valide les vues custom AMUE contre le schéma actif (dry-run) + rapport email',

    # Déclenchement manuel uniquement
    schedule=None,
    start_date=DEFAULT_START_DATE,
    catchup=False,
    max_active_runs=1,

    tags=['amue', 'bluegreen', 'views', 'validation'],

    on_failure_callback=send_failure_notification,

    default_args=standard_default_args(),
)
def amue_validate_views():
    """
    DAG de validation des vues custom (dry-run).

    Workflow :
        schema_info = detect_active_schema()
                        ↓
        result      = validate_custom_views(schema_info)
                        ↓
        send_validation_report(result)
    """
    schema_info = detect_active_schema()
    result = validate_custom_views(schema_info)
    send_validation_report(result)


validate_views_dag = amue_validate_views()
