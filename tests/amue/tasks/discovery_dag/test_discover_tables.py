# tests/amue/tasks/discovery_dag/test_discover_tables.py
"""Tests unitaires pour la task discover_tables."""
from unittest.mock import patch, MagicMock


class TestDiscoverTables:
    """Tests pour la task de découverte des tables exposées par le statut API AMUE."""

    @patch('amue.tasks.discovery_dag.discover_tables.VarMgr')
    @patch('amue.tasks.discovery_dag.discover_tables.TableConfigManager')
    @patch('amue.application.api_source_factory.get_status_checker')
    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook')
    def test_separates_new_from_known_tables(self, MockHook, mock_get_checker, MockTCM, MockVarMgr):
        """Les tables absentes de splus_admin.amue_tables sont classées en 'new'."""
        from amue.tasks.discovery_dag.discover_tables import discover_tables

        checker = MagicMock()
        checker.get_current_status.return_value = {'CSKS': {}, 'LFA1': {}, 'T001': {}}
        mock_get_checker.return_value = checker
        MockTCM.return_value.get_tables_config.return_value = [{'table_name': 'csks'}]

        result = discover_tables.function()

        assert result['available'] == ['CSKS', 'LFA1', 'T001']
        assert result['known'] == ['CSKS']
        assert result['new'] == ['LFA1', 'T001']

    @patch('amue.tasks.discovery_dag.discover_tables.VarMgr')
    @patch('amue.tasks.discovery_dag.discover_tables.TableConfigManager')
    @patch('amue.application.api_source_factory.get_status_checker')
    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook')
    def test_persists_new_tables_in_variable(self, MockHook, mock_get_checker, MockTCM, MockVarMgr):
        """La liste des tables nouvelles est sauvegardée dans la Variable Airflow dédiée."""
        from amue.tasks.discovery_dag.discover_tables import discover_tables, DISCOVERED_TABLES_VARIABLE

        checker = MagicMock()
        checker.get_current_status.return_value = {'T001': {}}
        mock_get_checker.return_value = checker
        MockTCM.return_value.get_tables_config.return_value = []

        discover_tables.function()

        MockVarMgr.set.assert_called_once_with(DISCOVERED_TABLES_VARIABLE, ['T001'])

    @patch('amue.tasks.discovery_dag.discover_tables.VarMgr')
    @patch('amue.tasks.discovery_dag.discover_tables.TableConfigManager')
    @patch('amue.application.api_source_factory.get_status_checker')
    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook')
    def test_no_new_table_when_all_already_registered(self, MockHook, mock_get_checker, MockTCM, MockVarMgr):
        """Aucune table 'new' si toutes les tables de l'API sont déjà enregistrées."""
        from amue.tasks.discovery_dag.discover_tables import discover_tables

        checker = MagicMock()
        checker.get_current_status.return_value = {'CSKS': {}}
        mock_get_checker.return_value = checker
        MockTCM.return_value.get_tables_config.return_value = [{'table_name': 'csks'}]

        result = discover_tables.function()

        assert result['new'] == []
        MockVarMgr.set.assert_called_once_with('amue_discovered_new_tables', [])
