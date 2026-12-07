# tests/amue/tasks/sync_dag/test_send_sync_report.py
"""Tests unitaires pour la task send_sync_report (AMUE)."""
from unittest.mock import patch

MODULE = 'amue.tasks.sync_dag.send_sync_report'


def _report_fn(sync_result):
    from amue.tasks.sync_dag.send_sync_report import send_sync_report
    return send_sync_report.function(sync_result)


class TestSendSyncReportSkipped:
    def test_returns_without_sending_when_skipped(self):
        result = _report_fn({'status': 'skipped'})

        assert result == {'sent': False, 'reason': 'skipped'}


class TestSendSyncReportSuccess:
    @patch(f'{MODULE}.NotificationService')
    def test_success_notifies_with_imported_tables(self, MockService):
        mock_service = MockService.return_value
        mock_service.notify_sync_success.return_value = True
        mock_service.recipients = ['admin@example.com']

        sync_result = {
            'status': 'success',
            'tables_failed': 0,
            'source_schema': 'splus_blue',
            'target_schema': 'splus_green',
            'details': [
                {'table_name': 'csks', 'rows_copied': 10, 'status': 'success'},
                {'table_name': 'prps', 'status': 'error', 'error': 'timeout'},
            ],
        }

        result = _report_fn(sync_result)

        assert result == {'sent': True, 'recipients': ['admin@example.com']}
        call_args = mock_service.notify_sync_success.call_args[0][0]
        assert call_args['sync_source'] == 'splus_blue'
        assert call_args['sync_target'] == 'splus_green'
        # Seules les tables en succès sont listées
        assert call_args['tables_imported'] == [
            {'table_name': 'csks', 'rows_inserted': 10, 'status': 'success'}
        ]

    @patch(f'{MODULE}.NotificationService')
    def test_partial_status_uses_success_notification_path(self, MockService):
        mock_service = MockService.return_value
        mock_service.notify_sync_success.return_value = True
        mock_service.recipients = []

        sync_result = {
            'status': 'partial',
            'tables_failed': 1,
            'source_schema': 'splus_blue',
            'target_schema': 'splus_green',
            'details': [],
        }

        result = _report_fn(sync_result)

        assert result['sent'] is True
        mock_service.notify_sync_success.assert_called_once()
        mock_service.notify_error.assert_not_called()

    @patch(f'{MODULE}.NotificationService')
    def test_missing_optional_fields_use_defaults(self, MockService):
        mock_service = MockService.return_value
        mock_service.notify_sync_success.return_value = False
        mock_service.recipients = []

        result = _report_fn({'status': 'success'})

        assert result == {'sent': False, 'recipients': []}
        call_args = mock_service.notify_sync_success.call_args[0][0]
        assert call_args['sync_source'] == '?'
        assert call_args['sync_target'] == '?'
        assert call_args['tables_imported'] == []


class TestSendSyncReportError:
    @patch(f'{MODULE}.NotificationService')
    def test_error_status_notifies_with_error_details(self, MockService):
        mock_service = MockService.return_value
        mock_service.notify_error.return_value = True
        mock_service.recipients = ['admin@example.com']

        sync_result = {
            'status': 'error',
            'tables_failed': 2,
            'source_schema': 'splus_blue',
            'target_schema': 'splus_green',
            'details': [
                {'table_name': 'csks', 'status': 'error', 'error': 'timeout'},
                {'table_name': 'prps', 'status': 'error', 'error': 'connexion perdue'},
            ],
        }

        result = _report_fn(sync_result)

        assert result == {'sent': True, 'recipients': ['admin@example.com']}
        call_args = mock_service.notify_error.call_args[0][0]
        assert call_args['dag_id'] == 'amue_sync_schemas'
        assert call_args['error_type'] == 'SyncError'
        assert 'csks: timeout' in call_args['error_message']
        assert 'prps: connexion perdue' in call_args['error_message']
        mock_service.notify_sync_success.assert_not_called()


class TestSendSyncReportNotificationFailure:
    @patch(f'{MODULE}.NotificationService')
    def test_notification_exception_is_caught_and_reported(self, MockService):
        mock_service = MockService.return_value
        mock_service.notify_sync_success.side_effect = Exception("SMTP indisponible")

        result = _report_fn({'status': 'success', 'details': []})

        assert result == {'sent': False, 'error': 'SMTP indisponible'}
