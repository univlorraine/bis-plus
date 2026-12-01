# tests/amue/tasks/discovery_dag/test_send_discovery_report.py
"""Tests unitaires pour la task send_discovery_report."""
from unittest.mock import patch


class TestSendDiscoveryReport:
    """Tests pour la task de rapport de la découverte de tables AMUE."""

    @patch('amue.tasks.discovery_dag.send_discovery_report.NotificationService')
    def test_sent_true_on_success(self, MockNotif):
        """sent=True quand notify_discovery_success() ne lève pas."""
        from amue.tasks.discovery_dag.send_discovery_report import send_discovery_report

        discovery = {'available': ['CSKS', 'LFA1'], 'new': ['LFA1']}

        result = send_discovery_report.function(discovery, added=['LFA1'], unknown=[], setup_triggered=True)

        assert result == {
            'sent': True,
            'available': 2,
            'new': 1,
            'added': 1,
            'unknown': 0,
            'setup_triggered': True,
        }

    @patch('amue.tasks.discovery_dag.send_discovery_report.NotificationService')
    def test_sent_false_when_notification_raises(self, MockNotif):
        """sent=False et pas de levée si notify_discovery_success() échoue (non bloquant)."""
        from amue.tasks.discovery_dag.send_discovery_report import send_discovery_report

        MockNotif.return_value.notify_discovery_success.side_effect = Exception("SMTP down")
        discovery = {'available': [], 'new': []}

        result = send_discovery_report.function(discovery, added=[], unknown=[], setup_triggered=False)

        assert result['sent'] is False

    @patch('amue.tasks.discovery_dag.send_discovery_report.NotificationService')
    def test_forwards_expected_payload_to_notifier(self, MockNotif):
        """Le payload transmis au notifier contient bien les compteurs et listes attendus."""
        from amue.tasks.discovery_dag.send_discovery_report import send_discovery_report

        discovery = {'available': ['CSKS', 'LFA1', 'T001'], 'new': ['LFA1', 'T001']}

        send_discovery_report.function(discovery, added=['LFA1'], unknown=['TYPO1'], setup_triggered=True)

        payload = MockNotif.return_value.notify_discovery_success.call_args[0][0]
        assert payload == {
            'dag_id': 'amue_table_discovery',
            'available': 3,
            'new': 2,
            'added': ['LFA1'],
            'unknown': ['TYPO1'],
            'setup_triggered': True,
        }

    @patch('amue.tasks.discovery_dag.send_discovery_report.NotificationService')
    def test_handles_missing_discovery_keys(self, MockNotif):
        """Fonctionne avec un dict discovery incomplet (clés absentes → listes vides)."""
        from amue.tasks.discovery_dag.send_discovery_report import send_discovery_report

        result = send_discovery_report.function({}, added=[], unknown=[], setup_triggered=False)

        assert result['available'] == 0
        assert result['new'] == 0
