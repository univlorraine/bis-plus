"""
Tests unitaires pour AdminStateManager
"""
import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone


def make_manager():
    """Crée un AdminStateManager avec un hook mocké au niveau psycopg2 natif.

    AdminStateManager utilise hook.get_conn().cursor() directement (pas
    hook.get_first/run/get_records). Le mock reproduit cette chaîne :
        hook.get_conn() → mock_conn
        mock_conn.cursor() → mock_cursor
    """
    from common.application.admin_state_manager import AdminStateManager
    mock_hook = MagicMock()
    mock_cursor = MagicMock()
    mock_hook.get_conn.return_value.cursor.return_value = mock_cursor
    return AdminStateManager(postgres_hook=mock_hook), mock_hook, mock_cursor


class TestAdminStateManagerTimestamps:
    """Tests pour les timestamps de synchro"""

    def test_get_last_finish_timestamp_string(self):
        """Retourne la valeur ISO 8601 sous forme de chaîne"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = ('2026-02-17T10:18:22+00:00',)

        result = manager.get_last_finish_timestamp()

        assert result == '2026-02-17T10:18:22+00:00'

    def test_get_last_finish_timestamp_datetime(self):
        """Convertit un objet datetime en ISO 8601"""
        manager, _, cursor = make_manager()
        ts = datetime(2026, 2, 17, 10, 18, 22, tzinfo=timezone.utc)
        cursor.fetchone.return_value = (ts,)

        result = manager.get_last_finish_timestamp()

        assert '2026-02-17' in result

    def test_get_last_finish_timestamp_none(self):
        """Retourne None si jamais enregistré"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = (None,)

        result = manager.get_last_finish_timestamp()

        assert result is None

    def test_get_last_finish_timestamp_error(self):
        """Retourne None en cas d'erreur BDD"""
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        result = manager.get_last_finish_timestamp()

        assert result is None

    def test_set_last_finish_timestamp(self):
        """Enregistre le timestamp finish"""
        manager, _, cursor = make_manager()

        manager.set_last_finish_timestamp('2026-02-17T10:18:22+00:00')

        cursor.execute.assert_called_once()
        # cursor.execute(composable_query, (ts, ROW_ID)) — params = args[0][1]
        assert cursor.execute.call_args[0][1][0] == '2026-02-17T10:18:22+00:00'

    def test_get_last_successful_run_string(self):
        """Retourne la valeur ISO 8601"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = ('2026-02-17T12:00:00',)

        result = manager.get_last_successful_run()

        assert result == '2026-02-17T12:00:00'

    def test_get_last_successful_run_none(self):
        """Retourne None si jamais enregistré"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = (None,)

        result = manager.get_last_successful_run()

        assert result is None

    def test_set_last_successful_run(self):
        """Enregistre la date de dernier succès"""
        manager, _, cursor = make_manager()

        manager.set_last_successful_run('2026-02-17T12:00:00')

        cursor.execute.assert_called_once()
        assert cursor.execute.call_args[0][1][0] == '2026-02-17T12:00:00'


class TestAdminStateManagerReportStart:
    """Tests pour get/set last_report_start"""

    def test_get_last_report_start_string(self):
        """Retourne la valeur ISO 8601"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = ('2026-02-17T10:08:19+00:00',)

        result = manager.get_last_report_start()

        assert result == '2026-02-17T10:08:19+00:00'

    def test_get_last_report_start_datetime(self):
        """Convertit un objet datetime en ISO 8601"""
        manager, _, cursor = make_manager()
        ts = datetime(2026, 2, 17, 10, 8, 19, tzinfo=timezone.utc)
        cursor.fetchone.return_value = (ts,)

        result = manager.get_last_report_start()

        assert '2026-02-17' in result

    def test_get_last_report_start_none(self):
        """Retourne None si jamais enregistré"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = (None,)

        result = manager.get_last_report_start()

        assert result is None

    def test_get_last_report_start_no_row(self):
        """Retourne None si aucune ligne trouvée"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = None

        result = manager.get_last_report_start()

        assert result is None

    def test_get_last_report_start_error(self):
        """Retourne None en cas d'erreur BDD"""
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        result = manager.get_last_report_start()

        assert result is None

    def test_set_last_report_start(self):
        """Enregistre le timestamp de début du rapport"""
        manager, _, cursor = make_manager()

        manager.set_last_report_start('2026-02-17T10:08:19+00:00')

        cursor.execute.assert_called_once()
        assert cursor.execute.call_args[0][1][0] == '2026-02-17T10:08:19+00:00'

    def test_set_last_report_start_error_silent(self):
        """Erreur BDD ne propage pas d'exception"""
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        # Ne doit pas lever d'exception
        manager.set_last_report_start('2026-02-17T10:08:19+00:00')


class TestAdminStateManagerImportLock:
    """Tests pour la gestion du verrou d'import"""

    def test_try_acquire_import_lock_success(self):
        """Acquiert le verrou si non verrouillé"""
        manager, _, cursor = make_manager()
        cursor.fetchall.return_value = [(1,)]

        result = manager.try_acquire_import_lock('2026-02-17T10:00:00', 'corr-123')

        assert result is True

    def test_try_acquire_import_lock_already_locked(self):
        """Ne peut pas acquérir le verrou si déjà verrouillé"""
        manager, _, cursor = make_manager()
        cursor.fetchall.return_value = []

        result = manager.try_acquire_import_lock('2026-02-17T10:00:00', 'corr-123')

        assert result is False

    def test_try_acquire_import_lock_error(self):
        """Propage l'exception BDD (ne masque pas une erreur DB comme 'verrou occupé')"""
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.try_acquire_import_lock('2026-02-17T10:00:00', 'corr-123')

    def test_release_import_lock_success(self):
        """Libère le verrou quand il est tenu (RETURNING retourne une ligne)"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = (1,)

        result = manager.release_import_lock('blue')

        assert result is True
        cursor.execute.assert_called_once()

    def test_release_import_lock_error(self):
        """Reraise l'exception en cas d'erreur BDD (verrou potentiellement encore actif)"""
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.release_import_lock('blue')

    def test_release_lock_not_held_returns_false(self):
        """Retourne False si le verrou n'était pas tenu (RETURNING retourne None)"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = None

        result = manager.release_import_lock('blue')

        assert result is False

    def test_release_lock_not_held_logs_warning(self):
        """Log un warning si le verrou n'était pas tenu"""
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = None

        with patch('common.application.admin_state_manager.logger') as mock_logger:
            manager.release_import_lock('blue')

        mock_logger.warning.assert_called_once()
        assert 'non tenu' in mock_logger.warning.call_args[0][0]

    def test_force_release_lock(self):
        """Force la libération du verrou"""
        manager, _, cursor = make_manager()

        result = manager.force_release_lock()

        assert result is True
        cursor.execute.assert_called_once()

    def test_force_release_lock_reraises_on_db_error(self):
        """force_release_lock relance l'exception (le verrou reste potentiellement actif)."""
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.force_release_lock()


class TestAdminStateManagerTimestampsErrorsSilent:
    """Tests pour les branches except silencieuses des setters de timestamps."""

    def test_set_last_finish_timestamp_error_is_silent(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        # Ne doit pas lever
        manager.set_last_finish_timestamp('2026-02-17T10:18:22+00:00')

    def test_get_last_successful_run_error_returns_none(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        assert manager.get_last_successful_run() is None

    def test_set_last_successful_run_error_is_silent(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        # Ne doit pas lever
        manager.set_last_successful_run('2026-02-17T10:18:22+00:00')


class TestAdminStateManagerBlueGreenState:
    """Tests pour get_bluegreen_state / save_bluegreen_state."""

    def test_get_bluegreen_state_returns_populated_state(self):
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = (
            'green', '2026-01-01T00:00:00', '2026-01-02T00:00:00',
            True, '2026-01-03T00:00:00', 'run-42',
        )

        state = manager.get_bluegreen_state()

        assert state.last_import_schema == 'green'
        assert state.last_switch_timestamp == '2026-01-01T00:00:00'
        assert state.last_sync_timestamp == '2026-01-02T00:00:00'
        assert state.import_in_progress is True
        assert state.import_started_at == '2026-01-03T00:00:00'
        assert state.import_correlation_id == 'run-42'

    def test_get_bluegreen_state_defaults_none_fields_to_empty_string(self):
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = (None, None, None, False, None, None)

        state = manager.get_bluegreen_state()

        assert state.last_import_schema == ''
        assert state.last_switch_timestamp == ''
        assert state.import_correlation_id == ''

    def test_get_bluegreen_state_returns_default_when_no_row(self):
        manager, _, cursor = make_manager()
        cursor.fetchone.return_value = None

        state = manager.get_bluegreen_state()

        assert state.last_import_schema == ''
        assert state.import_in_progress is False

    def test_get_bluegreen_state_returns_default_on_db_error(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        state = manager.get_bluegreen_state()

        assert state.import_in_progress is False
        assert state.last_import_schema == ''

    def test_save_bluegreen_state_success(self):
        from common.domain.state_types import BlueGreenState
        manager, _, cursor = make_manager()
        state = BlueGreenState(
            last_import_schema='green', last_switch_timestamp='2026-01-01T00:00:00',
            last_sync_timestamp='', import_in_progress=True,
            import_started_at='2026-01-02T00:00:00', import_correlation_id='run-1',
        )

        result = manager.save_bluegreen_state(state)

        assert result is True
        cursor.execute.assert_called_once()
        params = cursor.execute.call_args[0][1]
        assert params[0] == 'green'
        assert params[2] is None  # last_sync_timestamp vide -> None
        assert params[3] is True

    def test_save_bluegreen_state_returns_false_on_db_error(self):
        from common.domain.state_types import BlueGreenState
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        result = manager.save_bluegreen_state(BlueGreenState())

        assert result is False


class TestAdminStateManagerSwitchAndSync:
    """Tests pour mark_switch_completed, update_import_timestamps, mark_sync_completed."""

    def test_mark_switch_completed_success(self):
        manager, _, cursor = make_manager()

        result = manager.mark_switch_completed('green')

        assert result is True
        cursor.execute.assert_called_once()
        params = cursor.execute.call_args[0][1]
        assert params[0] == 'green'

    def test_mark_switch_completed_returns_false_on_db_error(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        result = manager.mark_switch_completed('green')

        assert result is False

    def test_update_import_timestamps_passes_all_values(self):
        manager, _, cursor = make_manager()

        manager.update_import_timestamps(
            finish_timestamp='2026-01-01T00:00:00',
            report_start='2026-01-02T00:00:00',
            last_successful_run='2026-01-03T00:00:00',
        )

        cursor.execute.assert_called_once()
        params = cursor.execute.call_args[0][1]
        assert params[0] == '2026-01-01T00:00:00'
        assert params[1] == '2026-01-02T00:00:00'
        assert params[2] == '2026-01-03T00:00:00'

    def test_update_import_timestamps_reraises_on_db_error(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.update_import_timestamps(finish_timestamp='2026-01-01T00:00:00')

    def test_mark_sync_completed_success(self):
        manager, _, cursor = make_manager()

        result = manager.mark_sync_completed()

        assert result is True
        cursor.execute.assert_called_once()

    def test_mark_sync_completed_returns_false_on_db_error(self):
        manager, _, cursor = make_manager()
        cursor.execute.side_effect = Exception("DB error")

        result = manager.mark_sync_completed()

        assert result is False
