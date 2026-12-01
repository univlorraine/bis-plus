# tests/amue/tasks/rollback_dag/test_send_rollback_report.py
"""Tests unitaires pour la task send_rollback_report."""
from unittest.mock import patch


class TestSendRollbackReport:
    """Tests pour la task d'envoi du rapport de rollback."""

    @patch('amue.tasks.rollback_dag.send_rollback_report.NotificationService')
    def test_sent_true_on_success(self, MockNotif):
        """sent=True quand notify_rollback_success() ne lève pas."""
        from amue.tasks.rollback_dag.send_rollback_report import send_rollback_report

        rollback_result = {'rolled_back': True, 'previous_active': 'splus_green', 'new_active': 'splus_blue'}

        result = send_rollback_report.function(rollback_result)

        assert result == {'sent': True, 'previous_active': 'splus_green', 'new_active': 'splus_blue'}
        MockNotif.return_value.notify_rollback_success.assert_called_once_with({
            'dag_id': 'amue_rollback',
            'previous_active': 'splus_green',
            'new_active': 'splus_blue',
        })

    @patch('amue.tasks.rollback_dag.send_rollback_report.NotificationService')
    def test_sent_false_when_notification_raises(self, MockNotif):
        """sent=False et l'erreur est capturée (non bloquant) si l'envoi échoue."""
        from amue.tasks.rollback_dag.send_rollback_report import send_rollback_report

        MockNotif.return_value.notify_rollback_success.side_effect = Exception("SMTP down")

        result = send_rollback_report.function({'previous_active': 'splus_green', 'new_active': 'splus_blue'})

        assert result == {'sent': False, 'error': 'SMTP down'}

    @patch('amue.tasks.rollback_dag.send_rollback_report.NotificationService')
    def test_defaults_when_keys_missing(self, MockNotif):
        """Fonctionne avec un dict rollback_result incomplet (valeurs par défaut '?')."""
        from amue.tasks.rollback_dag.send_rollback_report import send_rollback_report

        result = send_rollback_report.function({})

        assert result == {'sent': True, 'previous_active': '?', 'new_active': '?'}
