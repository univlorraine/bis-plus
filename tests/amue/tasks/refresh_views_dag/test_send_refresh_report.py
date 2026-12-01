# tests/amue/tasks/refresh_views_dag/test_send_refresh_report.py
"""Tests unitaires pour la task send_refresh_report."""
from unittest.mock import patch


class TestSendRefreshReport:
    """Tests pour la task d'envoi du rapport de rafraîchissement des vues custom."""

    @patch('amue.tasks.refresh_views_dag.send_refresh_report.NotificationService')
    def test_sent_true_on_success(self, MockNotif):
        """sent=True quand notify_refresh_views_success() ne lève pas."""
        from amue.tasks.refresh_views_dag.send_refresh_report import send_refresh_report

        refresh_result = {'ok': 3, 'ko': 1, 'target_schema': 'splus_green', 'files_processed': ['v1.sql']}

        result = send_refresh_report.function(refresh_result)

        assert result == {'sent': True, 'ok': 3, 'ko': 1}

    @patch('amue.tasks.refresh_views_dag.send_refresh_report.NotificationService')
    def test_sent_false_when_notification_raises(self, MockNotif):
        """sent=False et l'erreur est capturée (non bloquant) si l'envoi échoue."""
        from amue.tasks.refresh_views_dag.send_refresh_report import send_refresh_report

        MockNotif.return_value.notify_refresh_views_success.side_effect = Exception("SMTP down")

        result = send_refresh_report.function({'ok': 0, 'ko': 0})

        assert result == {'sent': False, 'error': 'SMTP down'}

    @patch('amue.tasks.refresh_views_dag.send_refresh_report.NotificationService')
    def test_defaults_when_keys_missing(self, MockNotif):
        """Fonctionne avec un dict refresh_result incomplet (valeurs par défaut)."""
        from amue.tasks.refresh_views_dag.send_refresh_report import send_refresh_report

        result = send_refresh_report.function({})

        assert result == {'sent': True, 'ok': 0, 'ko': 0}
        payload = MockNotif.return_value.notify_refresh_views_success.call_args[0][0]
        assert payload['target_schema'] == '?'
        assert payload['files_processed'] == []
        assert payload['files_failed'] == []
