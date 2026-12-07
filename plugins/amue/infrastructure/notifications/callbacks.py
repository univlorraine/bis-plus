# amue/notifications/callbacks.py
"""
Layer: infrastructure

Callbacks Airflow pour les notifications.

Ce module fournit le point d'entree unique pour les callbacks Airflow,
remplacant les implementations dupliquees dans notification_service.py
et error_notifier.py.
"""
import logging

from airflow.sdk import Context

logger = logging.getLogger(__name__)


def send_failure_notification(context: Context) -> None:
    """
    Callback Airflow pour envoyer une notification en cas d'echec.

    Cette fonction est appelee automatiquement par Airflow quand:
    - Une tache echoue (task-level callback via on_failure_callback)
    - Un DAG echoue (dag-level callback via on_failure_callback)

    Usage dans le DAG:
        @dag(
            on_failure_callback=send_failure_notification,
            default_args={
                'on_failure_callback': send_failure_notification
            }
        )

    Args:
        context: Contexte Airflow (task_instance, exception, dag_run, ...).
    """
    logger.info("Déclenchement du callback d'erreur")

    from common.infrastructure.notifications.failure_callback_helpers import enrich_context_with_failed_tasks, notify_error_safe
    report = enrich_context_with_failed_tasks(context)

    def _make_service():
        # Import local pour eviter les imports circulaires
        from amue.infrastructure.notifications.notifier import NotificationService
        return NotificationService()

    notify_error_safe(report, _make_service)

    # Tente de générer un rapport partiel si des résultats d'import existent.
    # xcom_pull(task_ids='import_data', key='return_value') sans map_indexes
    # tire déjà toutes les valeurs mappées (cf. RuntimeTaskInstance.xcom_pull) —
    # inutile de lister les TaskInstance via dag_run pour les tirer une par une.
    try:
        task_instance = context.get('task_instance')
        if task_instance is not None:
            import_results = task_instance.xcom_pull(task_ids='import_data', key='return_value')
            if import_results and not isinstance(import_results, list):
                import_results = [import_results]
            if import_results:
                from amue.infrastructure.notifications.report_generator import AMUEReportGenerator
                generator = AMUEReportGenerator()
                partial_report = generator.generate_report(import_results, {})
                partial_report['status'] = 'partial_failure'
                logger.info(f"Rapport partiel généré ({len(import_results)} table(s) traitée(s) avant échec)")
    except Exception as report_err:
        logger.warning(f"Impossible de générer le rapport partiel: {report_err}")

    logger.info("Callback d'erreur terminé")


def send_success_notification(context: Context) -> None:
    """
    Callback Airflow pour envoyer une notification en cas de succes.

    Cette fonction peut etre utilisee comme callback de succes au niveau
    du DAG (on_success_callback).

    Note: Pour les imports AMUE, il est recommande d'utiliser directement
    le AMUEReportGenerator dans la task send_report plutot que ce callback,
    car il permet de generer un rapport plus detaille.

    Args:
        context: Contexte Airflow contenant:
            - task_instance: Instance de la tache
            - dag_run: Informations sur l'execution du DAG
            - execution_date: Date d'execution
    """
    logger.info("Déclenchement du callback de succès")

    try:
        # Import local pour eviter les imports circulaires
        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        # Extrait les donnees du contexte Airflow
        task_instance = context.get('task_instance')

        data = {
            'dag_id': task_instance.dag_id if task_instance else 'unknown',
            'execution_date': str(context.get('execution_date', '')),
            'duration': 'N/A',
            'tables_imported': [],
        }

        # Tente de recuperer les resultats depuis XCom si disponibles
        if task_instance is not None:
            try:
                # Recupere les resultats d'import si disponibles
                import_results = task_instance.xcom_pull(
                    task_ids='import_data',
                    key='return_value'
                )
                if import_results:
                    data['tables_imported'] = import_results
            except Exception as xcom_err:
                logger.warning(f"Impossible de récupérer les résultats XCom: {xcom_err}")

        success = service.notify_success(data)

        if success:
            logger.info("Notification de succès envoyée")
        else:
            logger.warning("Échec de l'envoi de la notification de succès")

    except Exception as e:
        logger.error(f"Erreur dans le callback de succes: {e}")

    logger.info("Callback de succès terminé")
