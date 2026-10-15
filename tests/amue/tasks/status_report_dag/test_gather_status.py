"""Tests pour la task gather_status (amue_status_report)."""
from unittest.mock import MagicMock, patch


class TestGatherStatus:
    """Tests pour la collecte de l'état système blue/green, lecture seule."""

    @patch('amue.tasks.status_report_dag.gather_status.AdminStateManager')
    @patch('amue.tasks.status_report_dag.gather_status.BlueGreenManager')
    def test_gather_status_no_import_in_progress(self, mock_bgm_cls, mock_admin_cls):
        """Aucun import en cours : lock_info est None, les autres champs sont renseignés."""
        from amue.tasks.status_report_dag.gather_status import gather_status

        mgr = MagicMock()
        mgr.get_active_schema.return_value = 'splus_green'
        mgr.get_inactive_schema.return_value = 'splus_blue'
        mgr.get_lock_info.return_value = None
        mock_bgm_cls.return_value = mgr

        admin = MagicMock()
        admin.get_last_successful_run.return_value = '2026-10-14T02:00:00+00:00'
        admin.get_last_report_start.return_value = '2026-10-14T01:55:00+00:00'
        mock_admin_cls.return_value = admin

        result = gather_status.function()

        assert result == {
            'active_schema': 'splus_green',
            'inactive_schema': 'splus_blue',
            'lock_info': None,
            'last_successful_run': '2026-10-14T02:00:00+00:00',
            'last_report_start': '2026-10-14T01:55:00+00:00',
        }

    @patch('amue.tasks.status_report_dag.gather_status.AdminStateManager')
    @patch('amue.tasks.status_report_dag.gather_status.BlueGreenManager')
    def test_gather_status_import_in_progress_stale(self, mock_bgm_cls, mock_admin_cls):
        """Import en cours et verrou signalé comme potentiellement bloqué (is_stale)."""
        from amue.tasks.status_report_dag.gather_status import gather_status

        mgr = MagicMock()
        mgr.get_active_schema.return_value = 'splus_blue'
        mgr.get_inactive_schema.return_value = 'splus_green'
        mgr.get_lock_info.return_value = {
            'import_in_progress': True,
            'import_started_at': '2026-10-14T00:00:00+00:00',
            'import_correlation_id': 'corr-123',
            'is_stale': True,
            'target_schema': 'splus_green',
        }
        mock_bgm_cls.return_value = mgr
        mock_admin_cls.return_value = MagicMock(
            get_last_successful_run=MagicMock(return_value=None),
            get_last_report_start=MagicMock(return_value=None),
        )

        result = gather_status.function()

        assert result['lock_info']['is_stale'] is True
        assert result['lock_info']['target_schema'] == 'splus_green'
        assert result['last_successful_run'] is None
