# tests/common/tasks/test_restore_inactive.py
"""Tests unitaires pour la task restore_inactive."""
from unittest.mock import MagicMock, patch

import pytest
from airflow.sdk.exceptions import AirflowSkipException

from common.tasks.restore_inactive import restore_inactive

MODULE = 'common.tasks.restore_inactive'


class FakeCursor:
    """Cursor factice : répond aux vérifications d'existence selon le schéma interrogé,
    et pose rowcount selon le type de requête (DELETE/INSERT)."""

    def __init__(self, existing_tables):
        """existing_tables: set de (schema, table_name_lower) considérées comme existantes."""
        self.existing_tables = existing_tables
        self.rowcount = 0
        self.executed = []
        self._next_fetchone = None
        self.delete_rowcount_by_table = {}
        self.insert_rowcount_by_table = {}

    def execute(self, query, params=None):
        # str() d'un sql.Composed non lié à une connexion rend le repr Python
        # ("Composed([SQL('DELETE FROM '), Identifier('csks'), ...])"), pas le SQL
        # réellement généré — donc recherche de sous-chaîne, jamais .startswith().
        q = str(query)
        self.executed.append((q, params))
        upper = q.upper()
        if 'INFORMATION_SCHEMA.TABLES' in upper:
            schema, tname = params[0], params[1]
            self._next_fetchone = ((schema, tname) in self.existing_tables,)
        elif 'DELETE FROM' in upper:
            # source_name est le seul paramètre ; on retrouve la table depuis le SQL composé
            self.rowcount = self.delete_rowcount_by_table.get(_table_from_sql(q), 0)
        elif 'INSERT INTO' in upper:
            self.rowcount = self.insert_rowcount_by_table.get(_table_from_sql(q), 0)

    def fetchone(self):
        return self._next_fetchone


def _table_from_sql(q):
    """Extrait un nom de table identifiable depuis la chaîne Composed (best-effort pour les tests)."""
    for candidate in ('csks', 'prps', 'lfa1'):
        if candidate in q.lower():
            return candidate
    return None


def _make_conn(cursor):
    conn = MagicMock()
    conn.cursor.return_value = cursor
    return conn


class TestRestoreInactiveSkipConditions:
    def test_skips_when_import_results_is_none(self):
        with pytest.raises(AirflowSkipException, match="n'a pas tourné"):
            restore_inactive.function([{'table_name': 'csks', 'target_schema': 'splus_blue'}], 'sifac_plus', None)

    def test_skips_when_no_tables(self):
        with pytest.raises(AirflowSkipException, match="Aucune table"):
            restore_inactive.function([], 'sifac_plus', [None])

    def test_skips_when_all_imports_succeeded(self):
        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]
        with pytest.raises(AirflowSkipException, match="Tous les imports ont réussi"):
            restore_inactive.function(tables, 'sifac_plus', [{'rows': 1}, {'rows': 2}])


class TestRestoreInactiveSchemaValidation:
    @patch(f'{MODULE}.BlueGreenManager')
    def test_raises_on_invalid_inactive_schema(self, MockBGM):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        tables = [{'table_name': 'csks', 'target_schema': 'public'}]  # schéma non autorisé

        with pytest.raises(ValueError, match="Schéma inactif non autorisé"):
            restore_inactive.function(tables, 'sifac_plus', [None])

    @patch(f'{MODULE}.BlueGreenManager')
    def test_raises_on_invalid_active_schema(self, MockBGM):
        MockBGM.return_value.get_active_schema.return_value = 'public'  # schéma non autorisé
        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]

        with pytest.raises(ValueError, match="Schéma actif non autorisé"):
            restore_inactive.function(tables, 'sifac_plus', [None])

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_returns_zero_without_db_access_when_inactive_equals_active(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_blue'
        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]  # identique à l'actif

        result = restore_inactive.function(tables, 'sifac_plus', [None])

        assert result == {'tables_restored': 0, 'rows_restored': 0}
        mock_create_hook.assert_not_called()


class TestRestoreInactiveExecution:
    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_restores_table_present_in_both_schemas(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables={('splus_blue', 'csks'), ('splus_green', 'csks')})
        cursor.delete_rowcount_by_table = {'csks': 3}
        cursor.insert_rowcount_by_table = {'csks': 5}
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]
        result = restore_inactive.function(tables, 'sifac_plus', [None, {'rows': 1}])

        assert result == {'tables_restored': 1, 'rows_restored': 5}
        conn.commit.assert_called_once()
        conn.close.assert_called_once()
        conn.rollback.assert_not_called()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_skips_table_absent_from_inactive_schema(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables=set())  # 'csks' absente de splus_blue
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]
        result = restore_inactive.function(tables, 'sifac_plus', [None])

        assert result == {'tables_restored': 0, 'rows_restored': 0}
        conn.commit.assert_called_once()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_counts_table_even_when_absent_from_active_schema(self, MockBGM, mock_create_hook):
        """Table présente dans l'inactif (DELETE exécuté) mais absente de l'actif
        (rien à restaurer) : comptée dans tables_restored avec 0 ligne insérée."""
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables={('splus_blue', 'csks')})  # pas dans splus_green
        cursor.delete_rowcount_by_table = {'csks': 2}
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]
        result = restore_inactive.function(tables, 'sifac_plus', [None])

        assert result == {'tables_restored': 1, 'rows_restored': 0}

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_deduplicates_exact_table_name_repeats(self, MockBGM, mock_create_hook):
        """Deux entrées identiques pour la même table (ex: listée par plusieurs sources
        de config) ne sont traitées qu'une fois — la dédup se fait sur la valeur brute,
        avant la normalisation en minuscules faite plus loin pour la requête SQL."""
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables={('splus_blue', 'csks'), ('splus_green', 'csks')})
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [
            {'table_name': 'csks', 'target_schema': 'splus_blue'},
            {'table_name': 'csks', 'target_schema': 'splus_blue'},  # doublon exact
        ]
        result = restore_inactive.function(tables, 'sifac_plus', [None])

        assert result['tables_restored'] == 1

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_skips_entries_without_table_name(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables=set())
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [
            {'table_name': 'csks', 'target_schema': 'splus_blue'},
            {'table_name': '', 'target_schema': 'splus_blue'},
            {'target_schema': 'splus_blue'},
        ]
        # Ne doit pas lever malgré les entrées incomplètes
        restore_inactive.function(tables, 'sifac_plus', [None])

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_rolls_back_and_reraises_on_error(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = MagicMock()
        cursor.execute.side_effect = Exception("DB error")
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]

        with pytest.raises(Exception, match="DB error"):
            restore_inactive.function(tables, 'sifac_plus', [None])

        conn.rollback.assert_called_once()
        conn.close.assert_called_once()
        conn.commit.assert_not_called()

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_sets_autocommit_false_on_connection(self, MockBGM, mock_create_hook):
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables=set())
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]
        restore_inactive.function(tables, 'sifac_plus', [None])

        assert conn.autocommit is False

    @patch(f'{MODULE}.create_postgres_hook')
    @patch(f'{MODULE}.BlueGreenManager')
    def test_restores_only_rows_matching_source_name(self, MockBGM, mock_create_hook):
        """Vérifie que source_name est bien transmis comme paramètre du DELETE/INSERT."""
        MockBGM.return_value.get_active_schema.return_value = 'splus_green'
        cursor = FakeCursor(existing_tables={('splus_blue', 'csks'), ('splus_green', 'csks')})
        conn = _make_conn(cursor)
        mock_create_hook.return_value.get_conn.return_value = conn

        tables = [{'table_name': 'csks', 'target_schema': 'splus_blue'}]
        restore_inactive.function(tables, 'ecc', [None])

        delete_call = next(p for q, p in cursor.executed if 'DELETE FROM' in q.upper())
        insert_call = next(p for q, p in cursor.executed if 'INSERT INTO' in q.upper())
        assert delete_call == ['ecc']
        assert insert_call == ['ecc']
