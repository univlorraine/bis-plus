# tests/amue/tasks/rollback_dag/test_perform_rollback.py
"""Tests unitaires pour la task perform_rollback."""
import pytest
from unittest.mock import patch


class TestPerformRollback:
    """Tests pour la task d'exécution du rollback blue/green."""

    def _check_result(self):
        return {'active_schema': 'splus_green', 'rollback_target': 'splus_blue', 'offline_schema': 'splus_blue_offline'}

    @patch('amue.tasks.rollback_dag.perform_rollback.ViewSwitcher')
    @patch('amue.tasks.rollback_dag.perform_rollback.BlueGreenManager')
    def test_performs_full_rollback_sequence(self, MockBGM, MockSwitcher):
        """Restaure l'offline, switche les vues, remet l'ancien actif en offline, marque l'état."""
        from amue.tasks.rollback_dag.perform_rollback import perform_rollback

        MockSwitcher.return_value.switch_views_to_schema.return_value = True

        result = perform_rollback.function(self._check_result())

        MockBGM.return_value.rename_schema_from_offline.assert_called_once_with('splus_blue')
        MockSwitcher.return_value.switch_views_to_schema.assert_called_once_with('splus_blue')
        MockBGM.return_value.rename_schema_to_offline.assert_called_once_with('splus_green')
        MockBGM.return_value.mark_switch_completed.assert_called_once()
        assert result == {'rolled_back': True, 'previous_active': 'splus_green', 'new_active': 'splus_blue'}

    @patch('amue.tasks.rollback_dag.perform_rollback.ViewSwitcher')
    @patch('amue.tasks.rollback_dag.perform_rollback.BlueGreenManager')
    def test_restores_offline_and_raises_when_switch_fails(self, MockBGM, MockSwitcher):
        """Si le switch de vues échoue, le schéma restauré est remis en offline et une erreur est levée."""
        from amue.tasks.rollback_dag.perform_rollback import perform_rollback

        MockSwitcher.return_value.switch_views_to_schema.return_value = False

        with pytest.raises(RuntimeError, match="Rollback échoué"):
            perform_rollback.function(self._check_result())

        MockBGM.return_value.rename_schema_to_offline.assert_called_once_with('splus_blue')
        MockBGM.return_value.mark_switch_completed.assert_not_called()
