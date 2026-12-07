# tests/amue/tasks/setup_dag/test_setup_table.py
"""Tests unitaires pour la task setup_table (wrapper de TableSetupOrchestrator)."""
from unittest.mock import patch


class TestSetupTable:
    @patch('amue.tasks.setup_dag.setup_table.TableSetupOrchestrator')
    def test_delegates_to_orchestrator(self, MockOrchestrator):
        from amue.tasks.setup_dag.setup_table import setup_table

        MockOrchestrator.return_value.run.return_value = {
            'table_name': 'csks',
            'status': 'success',
            'setup_status': 'ready',
            'created': False,
            'columns_count': 10,
            'error': None,
        }

        table_info = {'table_name': 'csks', 'enable': True}
        result = setup_table.function(table_info)

        assert result['table_name'] == 'csks'
        assert result['setup_status'] == 'ready'
        MockOrchestrator.return_value.run.assert_called_once_with(table_info)
