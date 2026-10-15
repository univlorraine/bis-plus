# amue/notifications/callbacks.py
"""
Layer: infrastructure

Callbacks Airflow pour les notifications.

Ce module fournit le point d'entree unique pour les callbacks Airflow,
remplacant les implementations dupliquees dans notification_service.py
et error_notifier.py.
"""
import logging
from typing import Any, Dict

logger = logging.getLogger(__name__)


def send_failure_notification(context: Dict[str, Any]) -> None:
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
        context: Contexte Airflow contenant:
            - task_instance: Instance de la tache en echec
            - exception: Exception survenue
            - dag_run: Informations sur l'execution du DAG
            - execution_date: Date d'execution
    """
    logger.info("Déclenchement du callback d'erreur")

    from common.infrastructure.notifications.failure_callback_helpers import enrich_context_with_failed_tasks, notify_error_safe
    enrich_context_with_failed_tasks(context)

    def _make_service():
        # Import local pour eviter les imports circulaires
        from amue.infrastructure.notifications.notifier import NotificationService
        return NotificationService()

    notify_error_safe(context, _make_service)

    # Tente de générer un rapport partiel si des résultats d'import existent.
    # En Airflow 3 (Task SDK), map_indexes='all' n'est plus valide.
    # On passe par le dag_run pour lister les TIs import_data réussies
    # et on tire leur XCom individuellement avec un map_index entier.
    try:
        task_instance = context.get('task_instance')
        dag_run = context.get('dag_run')
        if task_instance and dag_run:
            try:
                success_tis = dag_run.get_task_instances(state='success')
            except AttributeError:
                logger.debug("dag_run.get_task_instances() non disponible (Airflow 3 SDK) — rapport partiel ignoré")
                success_tis = []
            import_success_tis = [ti for ti in success_tis if ti.task_id == 'import_data']
            import_results = []
            for ti in import_success_tis:
                result = task_instance.xcom_pull(
                    task_ids='import_data',
                    key='return_value',
                    map_index=ti.map_index,
                )
                if result is not None:
                    import_results.append(result)
            if import_results:
                from amue.infrastructure.notifications.report_generator import AMUEReportGenerator
                generator = AMUEReportGenerator()
                report = generator.generate_report(import_results, {})
                report['status'] = 'partial_failure'
                logger.info(f"Rapport partiel généré ({len(import_results)} table(s) traitée(s) avant échec)")
    except Exception as report_err:
        logger.warning(f"Impossible de générer le rapport partiel: {report_err}")

    logger.info("Callback d'erreur terminé")


def send_success_notification(context: Dict[str, Any]) -> None:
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
        dag_run = context.get('dag_run')

        data = {
            'dag_id': task_instance.dag_id if task_instance else 'unknown',
            'execution_date': str(context.get('execution_date', '')),
            'duration': 'N/A',
            'tables_imported': [],
        }

        # Tente de recuperer les resultats depuis XCom si disponibles
        if dag_run:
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
