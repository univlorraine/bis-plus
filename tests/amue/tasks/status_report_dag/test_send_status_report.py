"""Tests pour la task send_status_report (amue_status_report)."""
from unittest.mock import patch


class TestSendStatusReport:
    """Tests pour l'envoi du rapport d'état système à la demande."""

    @patch('amue.tasks.status_report_dag.send_status_report.NotificationService')
    def test_sends_notification_with_gathered_status(self, MockNotif):
        """Transmet l'état collecté à notify_status_report, préfixé du dag_id."""
        from amue.tasks.status_report_dag.send_status_report import send_status_report

        status = {
            'active_schema': 'splus_green',
            'inactive_schema': 'splus_blue',
            'lock_info': None,
            'last_successful_run': '2026-10-14T02:00:00+00:00',
            'last_report_start': '2026-10-14T01:55:00+00:00',
        }

        result = send_status_report.function(status)

        assert result == {'sent': True}
        MockNotif.return_value.notify_status_report.assert_called_once_with({
            'dag_id': 'amue_status_report',
            **status,
        })

    @patch('amue.tasks.status_report_dag.send_status_report.NotificationService')
    def test_notification_failure_does_not_crash(self, MockNotif):
        """Un échec d'envoi (ex: SMTP down) est capturé, pas de bloquant pour le DAG."""
        from amue.tasks.status_report_dag.send_status_report import send_status_report

        MockNotif.return_value.notify_status_report.side_effect = RuntimeError("SMTP down")

        result = send_status_report.function({})

        assert result['sent'] is False
        assert 'SMTP down' in result['error']
