# tests/amue/tasks/sync_dag/test_init_sync.py
"""Tests unitaires pour la task init_sync (AMUE)."""
from unittest.mock import patch

MODULE = 'amue.tasks.sync_dag.init_sync'


def _init_sync_fn():
    from amue.tasks.sync_dag.init_sync import init_sync
    return init_sync.function()


class TestInitSync:
    @patch(f'{MODULE}.BlueGreenManager')
    def test_returns_source_and_target_schemas(self, MockBGM):
        bgm = MockBGM.return_value
        bgm.get_active_schema.return_value = 'splus_blue'
        bgm.get_inactive_schema.return_value = 'splus_green'

        result = _init_sync_fn()

        assert result == {
            'enabled': True,
            'source_schema': 'splus_blue',
            'target_schema': 'splus_green',
        }

    @patch(f'{MODULE}.BlueGreenManager')
    def test_renames_inactive_schema_from_offline(self, MockBGM):
        bgm = MockBGM.return_value
        bgm.get_active_schema.return_value = 'splus_blue'
        bgm.get_inactive_schema.return_value = 'splus_green'

        _init_sync_fn()

        bgm.rename_schema_from_offline.assert_called_once_with('splus_green')
