# tests/amue/tasks/validate_views_dag/test_send_validation_report.py
"""Tests unitaires pour la task send_validation_report."""
from unittest.mock import patch


class TestSendValidationReport:
    """Tests pour la task d'envoi du rapport de validation des vues custom."""

    @patch('amue.tasks.validate_views_dag.send_validation_report.NotificationService')
    def test_sent_true_on_success(self, MockNotif):
        """sent=True quand notify_custom_views_validation() ne lève pas."""
        from amue.tasks.validate_views_dag.send_validation_report import send_validation_report

        validation_result = {
            'ok': 3, 'ko': 1, 'target_schema': 'splus_green', 'files_processed': ['v1.sql'],
        }

        result = send_validation_report.function(validation_result)

        assert result == {'sent': True, 'ok': 3, 'ko': 1}

    @patch('amue.tasks.validate_views_dag.send_validation_report.NotificationService')
    def test_sent_false_when_notification_raises(self, MockNotif):
        """sent=False et l'erreur est capturée (non bloquant) si l'envoi échoue."""
        from amue.tasks.validate_views_dag.send_validation_report import send_validation_report

        MockNotif.return_value.notify_custom_views_validation.side_effect = Exception("SMTP down")

        result = send_validation_report.function({'ok': 0, 'ko': 0})

        assert result == {'sent': False, 'error': 'SMTP down'}

    @patch('amue.tasks.validate_views_dag.send_validation_report.NotificationService')
    def test_defaults_when_keys_missing(self, MockNotif):
        """Fonctionne avec un dict validation_result incomplet (valeurs par défaut)."""
        from amue.tasks.validate_views_dag.send_validation_report import send_validation_report

        result = send_validation_report.function({})

        assert result == {'sent': True, 'ok': 0, 'ko': 0}
        payload = MockNotif.return_value.notify_custom_views_validation.call_args[0][0]
        assert payload['target_schema'] == '?'
        assert payload['files_processed'] == []
        assert payload['files_failed'] == []
        assert payload['dag_id'] == 'amue_validate_views'
