# tests/amue/tasks/table_manage_dag/test_send_table_manage_report.py
"""Tests unitaires pour la task send_table_manage_report (AMUE)."""
from unittest.mock import patch

MODULE = 'amue.tasks.table_manage_dag.send_table_manage_report'


def _report_fn(result):
    from amue.tasks.table_manage_dag.send_table_manage_report import send_table_manage_report
    return send_table_manage_report.function(result)


class TestSendTableManageReport:
    @patch(f'{MODULE}.NotificationService')
    def test_sends_notification_with_result_merged(self, MockService):
        mock_service = MockService.return_value

        result = {'table': 'CSKS', 'action': 'disable', 'detail': 'désactivée'}
        outcome = _report_fn(result)

        assert outcome == {'sent': True}
        call_args = mock_service.notify_table_manage_success.call_args[0][0]
        assert call_args == {'dag_id': 'amue_table_manage', **result}

    @patch(f'{MODULE}.NotificationService')
    def test_notification_failure_is_caught_and_reported(self, MockService):
        MockService.return_value.notify_table_manage_success.side_effect = Exception("SMTP down")

        result = {'table': 'CSKS', 'action': 'enable', 'detail': 'activée'}
        outcome = _report_fn(result)

        assert outcome == {'sent': False, 'error': 'SMTP down'}
