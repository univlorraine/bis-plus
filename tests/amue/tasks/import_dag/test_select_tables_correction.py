# tests/amue/tasks/import_dag/test_select_tables_correction.py
"""Tests unitaires pour la task select_tables_correction (AMUE)."""
from unittest.mock import patch

import pytest
from airflow.exceptions import AirflowException

MODULE = 'amue.tasks.import_dag.select_tables_correction'


def _run(bluegreen_ctx, **mocks):
    from amue.tasks.import_dag.select_tables_correction import select_tables_correction
    return select_tables_correction.function(bluegreen_ctx)


class TestSelectTablesCorrectionAmue:
    @patch(f'{MODULE}.AMUETableFilter')
    @patch(f'{MODULE}.get_status_checker')
    @patch(f'{MODULE}.AMUEAPIHook')
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_assigns_target_schema_when_bluegreen_enabled(
        self, mock_require, MockTCM, MockHook, mock_get_checker, MockFilter
    ):
        mock_require.return_value = ['csks']
        MockTCM.return_value.get_tables_config.return_value = [
            {'table_name': 'csks', 'primary_key': 'id'}
        ]
        mock_get_checker.return_value.get_current_status.return_value = {'CSKS': {'status': 'OK'}}
        MockFilter.return_value.filter_tables.return_value = [{'table_name': 'csks'}]

        result = _run({'enabled': True, 'target_schema': 'splus_blue'})

        assert result == [{'table_name': 'csks', 'target_schema': 'splus_blue'}]

    @patch(f'{MODULE}.AMUETableFilter')
    @patch(f'{MODULE}.get_status_checker')
    @patch(f'{MODULE}.AMUEAPIHook')
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_target_schema_none_when_bluegreen_disabled(
        self, mock_require, MockTCM, MockHook, mock_get_checker, MockFilter
    ):
        mock_require.return_value = ['csks']
        MockTCM.return_value.get_tables_config.return_value = [
            {'table_name': 'csks', 'primary_key': 'id'}
        ]
        mock_get_checker.return_value.get_current_status.return_value = {'CSKS': {'status': 'OK'}}
        MockFilter.return_value.filter_tables.return_value = [{'table_name': 'csks'}]

        result = _run({'enabled': False, 'target_schema': 'splus_blue'})

        assert result == [{'table_name': 'csks', 'target_schema': None}]

    @patch(f'{MODULE}.AMUETableFilter')
    @patch(f'{MODULE}.get_status_checker')
    @patch(f'{MODULE}.AMUEAPIHook')
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_filters_config_to_selected_tables_case_insensitive(
        self, mock_require, MockTCM, MockHook, mock_get_checker, MockFilter
    ):
        mock_require.return_value = ['CSKS']
        MockTCM.return_value.get_tables_config.return_value = [
            {'table_name': 'csks', 'primary_key': 'id'},
            {'table_name': 'prps', 'primary_key': 'id'},
        ]
        mock_get_checker.return_value.get_current_status.return_value = {'CSKS': {'status': 'OK'}}
        MockFilter.return_value.filter_tables.return_value = []

        _run({'enabled': False})

        passed_config = MockFilter.call_args.kwargs['tables_config']
        assert [c['table_name'] for c in passed_config] == ['csks']

    @patch(f'{MODULE}.AMUETableFilter')
    @patch(f'{MODULE}.get_status_checker')
    @patch(f'{MODULE}.AMUEAPIHook')
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_raises_on_unknown_selected_table(
        self, mock_require, MockTCM, MockHook, mock_get_checker, MockFilter
    ):
        mock_require.return_value = ['inconnue']
        MockTCM.return_value.get_tables_config.return_value = [
            {'table_name': 'csks', 'primary_key': 'id'}
        ]

        with pytest.raises(AirflowException, match="inconnues ou absentes"):
            _run({'enabled': False})

        mock_get_checker.assert_not_called()

    @patch(f'{MODULE}.AMUETableFilter')
    @patch(f'{MODULE}.get_status_checker')
    @patch(f'{MODULE}.AMUEAPIHook')
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_calls_status_checker_with_api_hook(
        self, mock_require, MockTCM, MockHook, mock_get_checker, MockFilter
    ):
        mock_require.return_value = ['csks']
        MockTCM.return_value.get_tables_config.return_value = [
            {'table_name': 'csks', 'primary_key': 'id'}
        ]
        mock_get_checker.return_value.get_current_status.return_value = {'CSKS': {'status': 'OK'}}
        MockFilter.return_value.filter_tables.return_value = []

        _run({'enabled': False})

        mock_get_checker.assert_called_once_with(MockHook.return_value)
