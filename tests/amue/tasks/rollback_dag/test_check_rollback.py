# tests/amue/tasks/rollback_dag/test_check_rollback.py
"""Tests unitaires pour la task check_rollback."""
import pytest
from unittest.mock import patch


class TestCheckRollback:
    """Tests pour la task de vérification de la faisabilité du rollback blue/green."""

    @patch('amue.tasks.rollback_dag.check_rollback.BlueGreenManager')
    def test_rollback_possible_when_offline_schema_exists(self, MockBGM):
        """rollback_possible=True quand le schéma _offline existe."""
        from amue.tasks.rollback_dag.check_rollback import check_rollback

        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        MockBGM.return_value.get_inactive_schema.return_value = 'splus_blue'
        MockBGM.return_value.schema_exists.return_value = True

        result = check_rollback.function()

        MockBGM.return_value.schema_exists.assert_called_once_with('splus_blue_offline')
        assert result == {
            'rollback_possible': True,
            'active_schema': 'splus_green',
            'rollback_target': 'splus_blue',
            'offline_schema': 'splus_blue_offline',
        }

    @patch('amue.tasks.rollback_dag.check_rollback.BlueGreenManager')
    def test_raises_when_no_offline_schema(self, MockBGM):
        """Lève RuntimeError si aucun schéma offline n'est disponible."""
        from amue.tasks.rollback_dag.check_rollback import check_rollback

        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        MockBGM.return_value.get_inactive_schema.return_value = 'splus_blue'
        MockBGM.return_value.schema_exists.return_value = False

        with pytest.raises(RuntimeError, match="Rollback impossible"):
            check_rollback.function()
