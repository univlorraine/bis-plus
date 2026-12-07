# tests/ecc/tasks/import_dag/test_sync_to_active.py
"""Tests unitaires pour la task sync_to_active (ECC)."""
from unittest.mock import MagicMock, patch

import pytest

from ecc.infrastructure.config.settings import ECCDefaults

MODULE = 'ecc.tasks.import_dag.sync_to_active'


def _make_hooks(pk_rows=None, conn=None):
    """create_postgres_hook() est appelé 2 fois avec des args différents :
    une fois schema='splus_admin' (lecture PKs), une fois sans argument (sync).
    """
    admin_hook = MagicMock()
    admin_hook.get_records.return_value = pk_rows or []
    sync_hook = MagicMock()
    sync_hook.get_conn.return_value = conn or MagicMock()

    def _create_hook(schema=None):
        return admin_hook if schema == 'splus_admin' else sync_hook

    return _create_hook, admin_hook, sync_hook


class TestSyncToActiveEarlyReturns:
    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_returns_zero_when_no_distinct_inactive_schema(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'

        result = sync_to_active_fn([])

        assert result == {'tables_synced': 0, 'rows_synced': 0}
        mock_create_hook.assert_not_called()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_returns_zero_when_all_results_target_active_schema(self, MockBGM, mock_create_hook):
        """Aucun résultat n'a un target_schema différent de l'actif -> pas d'inactif distinct."""
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [{'table_name': 'csks', 'target_schema': 'splus_green', 'status': 'success'}]

        result = sync_to_active_fn(imported)

        assert result == {'tables_synced': 0, 'rows_synced': 0}
        mock_create_hook.assert_not_called()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_ignores_none_entries_in_imported(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [None, {'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'}]

        _, admin_hook, sync_hook = _make_hooks(pk_rows=[('csks', 'c_mandt')])
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook
        conn = sync_hook.get_conn.return_value
        cursor = conn.cursor.return_value
        cursor.fetchall.return_value = [('c_mandt',), ('name',)]

        # Ne doit pas lever malgré l'entrée None
        sync_to_active_fn(imported)

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_returns_zero_when_no_successful_tables(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [
            {'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'error'},
        ]

        result = sync_to_active_fn(imported)

        assert result == {'tables_synced': 0, 'rows_synced': 0}
        mock_create_hook.assert_not_called()


class TestSyncToActiveExecution:
    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_syncs_table_with_primary_key_and_columns(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [{'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'}]

        _, admin_hook, sync_hook = _make_hooks(pk_rows=[('csks', 'c_mandt, c_kostl')])
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook
        conn = sync_hook.get_conn.return_value
        cursor = conn.cursor.return_value
        cursor.fetchall.return_value = [('c_mandt',), ('c_kostl',), ('name',)]
        cursor.rowcount = 7

        result = sync_to_active_fn(imported)

        assert result == {'tables_synced': 1, 'rows_synced': 7}
        conn.commit.assert_called_once()
        conn.close.assert_called_once()

        # Dernier execute() = la requête de sync (après le SELECT columns)
        sync_call = cursor.execute.call_args_list[-1]
        sql_text, params = sync_call.args
        assert 'INSERT INTO splus_green.csks' in sql_text
        assert 'FROM splus_blue.csks' in sql_text
        assert '"c_mandt" = EXCLUDED."c_mandt"' not in sql_text  # PK exclue du SET
        assert '"name" = EXCLUDED."name"' in sql_text  # colonne non-PK incluse
        assert params == [ECCDefaults.SOURCE_NAME, ECCDefaults.PROTECTED_SOURCE]

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_skips_table_without_primary_key(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [{'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'}]

        _, admin_hook, sync_hook = _make_hooks(pk_rows=[])  # pas de PK trouvée
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook

        result = sync_to_active_fn(imported)

        assert result == {'tables_synced': 0, 'rows_synced': 0}
        conn = sync_hook.get_conn.return_value
        conn.cursor.return_value.execute.assert_not_called()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_skips_table_missing_from_inactive_schema(self, MockBGM, mock_create_hook):
        """La table a une PK configurée mais n'existe pas (encore) dans le schéma inactif."""
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [{'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'}]

        _, admin_hook, sync_hook = _make_hooks(pk_rows=[('csks', 'c_mandt')])
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook
        conn = sync_hook.get_conn.return_value
        cursor = conn.cursor.return_value
        cursor.fetchall.return_value = []  # pas de colonnes -> table absente

        result = sync_to_active_fn(imported)

        assert result == {'tables_synced': 0, 'rows_synced': 0}
        conn.commit.assert_called_once()  # transaction vide mais committée normalement

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_syncs_multiple_tables_and_sums_rows(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [
            {'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'},
            {'table_name': 'prps', 'target_schema': 'splus_blue', 'status': 'success'},
        ]

        _, admin_hook, sync_hook = _make_hooks(
            pk_rows=[('csks', 'c_mandt'), ('prps', 'c_mandt')],
        )
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook
        conn = sync_hook.get_conn.return_value
        cursor = conn.cursor.return_value
        cursor.fetchall.return_value = [('c_mandt',), ('name',)]
        cursor.rowcount = 3

        result = sync_to_active_fn(imported)

        assert result == {'tables_synced': 2, 'rows_synced': 6}

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_rolls_back_and_reraises_on_error(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [{'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'}]

        _, admin_hook, sync_hook = _make_hooks(pk_rows=[('csks', 'c_mandt')])
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook
        conn = sync_hook.get_conn.return_value
        cursor = conn.cursor.return_value
        cursor.execute.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            sync_to_active_fn(imported)

        conn.rollback.assert_called_once()
        conn.close.assert_called_once()
        conn.commit.assert_not_called()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_sets_autocommit_false(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        imported = [{'table_name': 'csks', 'target_schema': 'splus_blue', 'status': 'success'}]

        _, admin_hook, sync_hook = _make_hooks(pk_rows=[])
        mock_create_hook.side_effect = lambda schema=None: admin_hook if schema == 'splus_admin' else sync_hook

        sync_to_active_fn(imported)

        conn = sync_hook.get_conn.return_value
        assert conn.autocommit is False


def sync_to_active_fn(imported):
    """Helper : appelle la fonction réelle de la task (contourne le wrapper @task)."""
    from ecc.tasks.import_dag.sync_to_active import sync_to_active
    return sync_to_active.function(imported)
