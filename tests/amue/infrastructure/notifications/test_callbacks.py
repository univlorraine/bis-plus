# tests/notifications/test_callbacks.py
"""Tests unitaires pour les callbacks Airflow."""
from unittest.mock import MagicMock, patch


def make_context(with_exception=True, with_ti=True):
    """Construit un contexte Airflow minimal."""
    ctx = {}
    if with_exception:
        ctx['exception'] = Exception("Task failed")
    if with_ti:
        ti = MagicMock()
        ti.dag_id = 'test_dag'
        ti.xcom_pull.return_value = None
        ctx['task_instance'] = ti
    ctx['dag_run'] = MagicMock()
    ctx['execution_date'] = '2026-03-17T02:00:00'
    return ctx


class TestSendFailureNotification:
    """Tests pour send_failure_notification (callback niveau task — email uniquement)."""

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_calls_notify_error(self, MockNS):
        """notify_error() est appelé (contexte task-level : rien à enrichir, rapport vide)."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True
        ctx = make_context()

        send_failure_notification(ctx)

        MockNS.return_value.notify_error.assert_called_once_with({})

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_sends_notification_at_dag_level_without_exception(self, MockNS):
        """notify_error() est appelé même sans exception (callback niveau DAG)."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True
        ctx = make_context(with_exception=False)
        send_failure_notification(ctx)

        MockNS.return_value.notify_error.assert_called_once()

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_does_not_raise_on_notify_error_failure(self, MockNS):
        """Une exception dans notify_error() est swallowée."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.side_effect = Exception("SMTP down")
        ctx = make_context()

        # Ne doit pas lever
        send_failure_notification(ctx)

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_dag_level_extracts_failed_tasks(self, MockNS):
        """Au niveau DAG (sans exception), failed_tasks est extrait du dag_run."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True

        failed_ti = MagicMock()
        failed_ti.task_id = 'import_data'
        failed_ti.map_index = 2
        failed_ti.duration = 12.5

        ctx = make_context(with_exception=False)
        ctx['dag_run'].get_task_instances.return_value = [failed_ti]

        send_failure_notification(ctx)

        assert 'failed_tasks' in ctx
        assert ctx['failed_tasks'][0]['task_id'] == 'import_data'
        assert ctx['failed_tasks'][0]['map_index'] == 2
        assert ctx['failed_tasks'][0]['duration'] == 12.5
        assert 'import_data[2]' in ctx['error_message']

    @patch('amue.infrastructure.notifications.report_generator.AMUEReportGenerator')
    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_generates_partial_report_when_xcom_results_available(self, MockNS, MockRG):
        """Génère un rapport partiel via dag_run (API Airflow 3 : map_index entier)."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True

        import_result = {'table_name': 'CSKS', 'rows_inserted': 1000}

        # Simule une TI import_data réussie retournée par dag_run
        success_ti = MagicMock()
        success_ti.task_id = 'import_data'
        success_ti.map_index = 0

        ctx = make_context()
        ctx['dag_run'].get_task_instances.return_value = [success_ti]
        ctx['task_instance'].xcom_pull.return_value = import_result

        send_failure_notification(ctx)

        MockRG.return_value.generate_report.assert_called_once()
        call_args = MockRG.return_value.generate_report.call_args[0]
        assert import_result in call_args[0]

    @patch('amue.infrastructure.notifications.report_generator.AMUEReportGenerator')
    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_partial_report_failure_is_logged_and_does_not_block_callback(self, MockNS, MockRG):
        """Un échec de génération du rapport partiel est journalisé, pas propagé."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True
        MockRG.return_value.generate_report.side_effect = Exception("erreur génération rapport")

        success_ti = MagicMock()
        success_ti.task_id = 'import_data'
        success_ti.map_index = 0

        ctx = make_context()
        ctx['dag_run'].get_task_instances.return_value = [success_ti]
        ctx['task_instance'].xcom_pull.return_value = {'table_name': 'CSKS', 'rows_inserted': 1000}

        # Ne doit pas lever malgré l'échec de generate_report
        send_failure_notification(ctx)

        MockNS.return_value.notify_error.assert_called_once()

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_no_partial_report_when_no_ti(self, MockNS):
        """Pas de rapport partiel si task_instance absent du contexte."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True

        ctx = make_context(with_ti=False)
        # Ne doit pas lever
        send_failure_notification(ctx)

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_does_not_call_bluegreen_manager(self, MockNS, MockBGM):
        """send_failure_notification ne touche pas au blue/green (rollback délégué à dag_failure_rollback)."""
        from amue.infrastructure.notifications.callbacks import send_failure_notification

        MockNS.return_value.notify_error.return_value = True
        ctx = make_context()

        send_failure_notification(ctx)

        MockBGM.assert_not_called()


class TestSendSuccessNotification:
    """Tests pour send_success_notification."""

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_calls_notify_success(self, MockNS):
        """notify_success() est appelé."""
        from amue.infrastructure.notifications.callbacks import send_success_notification

        MockNS.return_value.notify_success.return_value = True
        ctx = make_context(with_exception=False)

        send_success_notification(ctx)

        MockNS.return_value.notify_success.assert_called_once()

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_dag_id_in_notification_data(self, MockNS):
        """Le dag_id est inclus dans les données de notification."""
        from amue.infrastructure.notifications.callbacks import send_success_notification

        MockNS.return_value.notify_success.return_value = True
        ctx = make_context(with_exception=False)
        ctx['task_instance'].dag_id = 'amue_multi_table_import'

        send_success_notification(ctx)

        call_data = MockNS.return_value.notify_success.call_args[0][0]
        assert call_data['dag_id'] == 'amue_multi_table_import'

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_does_not_raise_on_failure(self, MockNS):
        """Une exception dans notify_success() est swallowée."""
        from amue.infrastructure.notifications.callbacks import send_success_notification

        MockNS.return_value.notify_success.side_effect = Exception("SMTP down")
        ctx = make_context(with_exception=False)

        # Ne doit pas lever
        send_success_notification(ctx)

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_includes_xcom_import_results_when_available(self, MockNS):
        """Les résultats XCom sont inclus dans tables_imported quand disponibles."""
        from amue.infrastructure.notifications.callbacks import send_success_notification

        MockNS.return_value.notify_success.return_value = True
        ctx = make_context(with_exception=False)
        ctx['task_instance'].xcom_pull.return_value = [{'table_name': 'csks'}]

        send_success_notification(ctx)

        call_data = MockNS.return_value.notify_success.call_args[0][0]
        assert call_data['tables_imported'] == [{'table_name': 'csks'}]

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_xcom_pull_failure_is_logged_and_does_not_block_notification(self, MockNS):
        """Un échec de xcom_pull est journalisé mais n'empêche pas l'envoi."""
        from amue.infrastructure.notifications.callbacks import send_success_notification

        MockNS.return_value.notify_success.return_value = True
        ctx = make_context(with_exception=False)
        ctx['task_instance'].xcom_pull.side_effect = Exception("XCom backend down")

        send_success_notification(ctx)

        MockNS.return_value.notify_success.assert_called_once()
        call_data = MockNS.return_value.notify_success.call_args[0][0]
        assert call_data['tables_imported'] == []

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    def test_logs_warning_when_notify_success_returns_false(self, MockNS, caplog):
        """notify_success() renvoie False -> avertissement loggé (pas d'exception)."""
        from amue.infrastructure.notifications.callbacks import send_success_notification

        MockNS.return_value.notify_success.return_value = False
        ctx = make_context(with_exception=False)

        with caplog.at_level('WARNING'):
            send_success_notification(ctx)

        assert any("Échec de l'envoi" in m for m in caplog.messages)
