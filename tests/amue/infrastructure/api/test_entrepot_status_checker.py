"""
Tests unitaires pour EntrepotStatusChecker
"""
import pytest
from unittest.mock import MagicMock, patch


def _varmgr(mock_varmgr, univ='ul', endpoint='https://entrepot.fr/${univ}/api'):
    _vars = {'universite': univ, 'api_endpoint_entrepot': endpoint}
    mock_varmgr.get.side_effect = lambda key, default=None: _vars.get(key, default)
    mock_varmgr.get_required.side_effect = lambda key, error_msg=None: _vars[key]


class TestEntrepotStatusCheckerInit:
    """Tests pour l'initialisation de EntrepotStatusChecker"""

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_init_success(self, mock_varmgr):
        """Initialisation réussie, base_endpoint résolu et sans slash final"""
        _varmgr(mock_varmgr, endpoint='https://entrepot.fr/${univ}/api/')

        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        mock_api_hook = MagicMock()
        checker = EntrepotStatusChecker(mock_api_hook)

        assert checker.api_hook == mock_api_hook
        assert checker.base_endpoint == 'https://entrepot.fr/ul/api'

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_init_missing_universite(self, mock_varmgr):
        """Échec si variable universite manquante"""
        from airflow.exceptions import AirflowException

        mock_varmgr.get_required.side_effect = AirflowException("La variable 'univ' doit être définie")

        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        with pytest.raises(AirflowException, match="univ"):
            EntrepotStatusChecker(MagicMock())

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_init_unknown_placeholder_raises(self, mock_varmgr):
        """Placeholder inconnu dans api_endpoint_entrepot lève AirflowException."""
        from airflow.exceptions import AirflowException

        _varmgr(mock_varmgr, endpoint='https://entrepot.fr/${unknown}/api')

        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        with pytest.raises(AirflowException, match="Placeholder inconnu"):
            EntrepotStatusChecker(MagicMock())


class TestEntrepotStatusCheckerGetCurrentStatus:
    """Tests pour get_current_status"""

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_success(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.return_value = {
            'status': [{'name': 'csks', 'status': 'OK', 'mode': 'FULL', 'count': 1000, 'row_size': 100}],
        }
        checker = EntrepotStatusChecker(hook)

        result = checker.get_current_status()

        hook.call_api.assert_called_once_with('https://entrepot.fr/ul/api/rpc/get_status')
        assert result['CSKS']['status'] == 'OK'

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_invalid_response_raises(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.return_value = {'invalid': 'response'}
        checker = EntrepotStatusChecker(hook)

        with pytest.raises(ValueError, match="Format réponse invalide"):
            checker.get_current_status()

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_non_dict_response_raises(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.return_value = "not a dict"
        checker = EntrepotStatusChecker(hook)

        with pytest.raises(ValueError, match="Format réponse invalide"):
            checker.get_current_status()


class TestEntrepotStatusCheckerFetchFullStatus:
    """Tests pour fetch_full_status"""

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_success(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.return_value = {
            'finish': '2026-01-15T10:30:00',
            'start': '2026-01-15T10:00:00',
            'status': [{'name': 'csks', 'status': 'OK', 'mode': 'FULL', 'count': 1000, 'row_size': 100}],
        }
        checker = EntrepotStatusChecker(hook)

        result = checker.fetch_full_status()

        assert result['http_status'] == 200
        assert result['finish'] == '2026-01-15T10:30:00'
        assert result['start'] == '2026-01-15T10:00:00'
        assert 'CSKS' in result['tables_status']

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_no_finish(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.return_value = {'status': []}
        checker = EntrepotStatusChecker(hook)

        result = checker.fetch_full_status()

        assert result['finish'] is None

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_non_dict_response(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.return_value = "not a dict"
        checker = EntrepotStatusChecker(hook)

        result = checker.fetch_full_status()

        assert result['http_status'] == 200
        assert result['tables_status'] == {}
        assert result['raw_response'] == "not a dict"

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_error_with_response_status_code(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        error = Exception("Connection error")
        mock_response = MagicMock()
        mock_response.status_code = 503
        error.response = mock_response
        hook.call_api.side_effect = error
        checker = EntrepotStatusChecker(hook)

        result = checker.fetch_full_status()

        assert result['http_status'] == 503
        assert result['tables_status'] == {}
        assert 'error' in result

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_error_without_response_defaults_to_500(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        hook = MagicMock()
        hook.call_api.side_effect = Exception("boom")
        checker = EntrepotStatusChecker(hook)

        result = checker.fetch_full_status()

        assert result['http_status'] == 500


class TestEntrepotStatusCheckerParseTablesStatus:
    """Tests pour _parse_tables_status"""

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_valid_list(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        checker = EntrepotStatusChecker(MagicMock())
        result = checker._parse_tables_status([
            {'name': 'csks', 'status': 'OK', 'mode': 'FULL', 'count': 1000, 'row_size': 100, 'finish': 'x'},
        ])

        assert result['CSKS']['status'] == 'OK'
        assert result['CSKS']['finish'] == 'x'

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_non_list_returns_empty_dict(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        checker = EntrepotStatusChecker(MagicMock())

        assert checker._parse_tables_status("not a list") == {}

    @patch('amue.infrastructure.api.entrepot_status_checker.VarMgr')
    def test_skips_non_dict_entries_and_missing_name(self, mock_varmgr):
        _varmgr(mock_varmgr)
        from amue.infrastructure.api.entrepot_status_checker import EntrepotStatusChecker

        checker = EntrepotStatusChecker(MagicMock())
        result = checker._parse_tables_status([
            "not a dict",
            {'status': 'OK'},
            {'name': '', 'status': 'OK'},
            {'name': 'CSKS', 'status': 'OK'},
        ])

        assert list(result.keys()) == ['CSKS']
