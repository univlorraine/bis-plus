# tests/amue/application/test_api_source_factory.py
"""Tests unitaires pour api_source_factory (sélection cdv/entrepot)."""
import pytest
from unittest.mock import MagicMock, patch

import amue.application.api_source_factory as factory


@pytest.fixture(autouse=True)
def reset_registry():
    """_SOURCE_REGISTRY est un cache module-level : on l'efface entre chaque test."""
    factory._SOURCE_REGISTRY = {}
    yield
    factory._SOURCE_REGISTRY = {}


def _varmgr(mock_varmgr, source='cdv', univ='ul', **endpoints):
    _vars = {'amue_api_source': source, 'universite': univ, **endpoints}
    mock_varmgr.get.side_effect = lambda key, default=None: _vars.get(key, default)
    mock_varmgr.get_required.side_effect = lambda key, error_msg=None: _vars[key]


class TestGetSource:
    @patch('amue.application.api_source_factory.VarMgr')
    def test_defaults_to_cdv(self, mock_varmgr):
        mock_varmgr.get.side_effect = lambda key, default=None: default

        assert factory._get_source() == 'cdv'

    @patch('amue.application.api_source_factory.VarMgr')
    def test_reads_amue_api_source_variable(self, mock_varmgr):
        mock_varmgr.get.side_effect = lambda key, default=None: 'entrepot' if key == 'amue_api_source' else default

        assert factory._get_source() == 'entrepot'


class TestResolveEndpoint:
    @patch('amue.application.api_source_factory.VarMgr')
    def test_substitutes_univ_placeholder(self, mock_varmgr):
        _varmgr(mock_varmgr, api_endpoint_admin='https://api.fr/${univ}/admin/')

        assert factory._resolve_endpoint('api_endpoint_admin') == 'https://api.fr/ul/admin'

    @patch('amue.application.api_source_factory.VarMgr')
    def test_unknown_placeholder_raises(self, mock_varmgr):
        from airflow.exceptions import AirflowException

        _varmgr(mock_varmgr, api_endpoint_admin='https://api.fr/${inconnu}/admin')

        with pytest.raises(AirflowException, match="Placeholder inconnu"):
            factory._resolve_endpoint('api_endpoint_admin')


class TestDispatch:
    @patch('amue.application.api_source_factory.VarMgr')
    def test_unknown_source_raises(self, mock_varmgr):
        from airflow.exceptions import AirflowException

        _varmgr(mock_varmgr, source='v2')

        with pytest.raises(AirflowException, match="v2.*non reconnue"):
            factory.get_status_checker(MagicMock())

    @patch('amue.application.api_source_factory.VarMgr')
    def test_registry_built_once_and_reused(self, mock_varmgr):
        """Le registre n'est construit qu'une fois (cache module-level)."""
        _varmgr(mock_varmgr, source='cdv', api_endpoint_admin='https://api.fr/${univ}/admin')

        with patch('amue.infrastructure.api.status_checker.AMUEStatusChecker') as MockChecker:
            factory.get_status_checker(MagicMock())
            factory.get_status_checker(MagicMock())

            assert MockChecker.call_count == 2
        assert factory._SOURCE_REGISTRY  # construit une seule fois, puis réutilisé


class TestCdvSource:
    @patch('amue.application.api_source_factory.VarMgr')
    def test_get_status_checker_builds_amue_status_checker(self, mock_varmgr):
        _varmgr(mock_varmgr, source='cdv', api_endpoint_admin='https://api.fr/${univ}/admin')
        hook = MagicMock()

        with patch('amue.infrastructure.api.status_checker.AMUEStatusChecker') as MockChecker:
            result = factory.get_status_checker(hook)

            MockChecker.assert_called_once_with(hook)
            assert result is MockChecker.return_value

    @patch('amue.application.api_source_factory.VarMgr')
    def test_get_data_streamer_resolves_table_endpoint(self, mock_varmgr):
        _varmgr(mock_varmgr, source='cdv', api_endpoint_table='https://api.fr/${univ}/table')
        hook = MagicMock()

        with patch('amue.infrastructure.api.data_streamer.AMUEDataStreamer') as MockStreamer:
            factory.get_data_streamer(hook)

            MockStreamer.assert_called_once_with(hook, 'https://api.fr/ul/table')

    @patch('amue.application.api_source_factory.VarMgr')
    def test_get_structure_fetcher_resolves_admin_endpoint(self, mock_varmgr):
        _varmgr(mock_varmgr, source='cdv', api_endpoint_admin='https://api.fr/${univ}/admin')
        hook = MagicMock()

        with patch('amue.domain.structure_fetcher.APIStructureFetcher') as MockFetcher:
            factory.get_structure_fetcher(hook)

            MockFetcher.assert_called_once_with(hook, 'https://api.fr/ul/admin')


class TestEntrepotSource:
    @patch('amue.application.api_source_factory.VarMgr')
    def test_get_status_checker_builds_entrepot_status_checker(self, mock_varmgr):
        _varmgr(mock_varmgr, source='entrepot')
        hook = MagicMock()

        with patch('amue.infrastructure.api.entrepot_status_checker.EntrepotStatusChecker') as MockChecker:
            result = factory.get_status_checker(hook)

            MockChecker.assert_called_once_with(hook)
            assert result is MockChecker.return_value

    @patch('amue.application.api_source_factory.VarMgr')
    def test_get_data_streamer_resolves_entrepot_endpoint(self, mock_varmgr):
        _varmgr(mock_varmgr, source='entrepot', api_endpoint_entrepot='https://entrepot.fr/${univ}/api')
        hook = MagicMock()

        with patch('amue.infrastructure.api.entrepot_data_streamer.EntrepotDataStreamer') as MockStreamer:
            factory.get_data_streamer(hook)

            MockStreamer.assert_called_once_with(hook, 'https://entrepot.fr/ul/api')

    @patch('amue.application.api_source_factory.VarMgr')
    def test_get_structure_fetcher_resolves_entrepot_endpoint(self, mock_varmgr):
        _varmgr(mock_varmgr, source='entrepot', api_endpoint_entrepot='https://entrepot.fr/${univ}/api')
        hook = MagicMock()

        with patch('amue.domain.entrepot_structure_fetcher.EntrepotStructureFetcher') as MockFetcher:
            factory.get_structure_fetcher(hook)

            MockFetcher.assert_called_once_with(hook, 'https://entrepot.fr/ul/api')
