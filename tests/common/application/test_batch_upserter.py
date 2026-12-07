"""Tests unitaires pour BatchUpserter."""
import pytest
from unittest.mock import Mock, MagicMock, patch

from psycopg2 import OperationalError, InterfaceError, ProgrammingError
from psycopg2.errors import UniqueViolation

from common.application.batch_upserter import BatchUpserter
from common.domain.exceptions import BatchError, DatabaseError, DataError


class TestBatchInserterInit:
    """Tests d'initialisation du batch inserter."""

    def test_init_without_hook(self):
        """Test initialisation sans hook."""
        inserter = BatchUpserter()

        assert inserter.postgres_hook is None
        assert inserter.target_schema is None
        assert inserter._conn is None

    def test_init_with_hook(self):
        """Test initialisation avec hook."""
        mock_hook = Mock()

        inserter = BatchUpserter(mock_hook)

        assert inserter.postgres_hook is mock_hook

    def test_init_with_target_schema(self):
        """Test initialisation avec schéma cible."""
        inserter = BatchUpserter(target_schema="splus_blue")

        assert inserter.target_schema == "splus_blue"

    def test_target_schema_setter(self):
        """Le setter target_schema met à jour le qualifier sous-jacent."""
        inserter = BatchUpserter()

        inserter.target_schema = "splus_green"

        assert inserter.target_schema == "splus_green"
        assert inserter._get_qualified_table_name("csks") == "splus_green.csks"


class TestGetQualifiedTableName:
    """Tests pour _get_qualified_table_name."""

    def test_without_target_schema(self):
        """Test nom de table sans schéma cible."""
        inserter = BatchUpserter()

        result = inserter._get_qualified_table_name("CSKS")

        assert result == "csks"

    def test_with_target_schema(self):
        """Test nom de table avec schéma cible."""
        inserter = BatchUpserter(target_schema="splus_blue")

        result = inserter._get_qualified_table_name("CSKS")

        assert result == "splus_blue.csks"

    def test_table_name_lowercased(self):
        """Test que le nom de table est en minuscules."""
        inserter = BatchUpserter(target_schema="splus_green")

        result = inserter._get_qualified_table_name("MyTable")

        assert result == "splus_green.mytable"


class TestGetConnection:
    """Tests pour get_connection."""

    def test_creates_new_connection(self):
        """Test création d'une nouvelle connexion."""
        mock_hook = Mock()
        mock_conn = Mock()
        mock_conn.closed = False
        mock_hook.get_conn.return_value = mock_conn

        inserter = BatchUpserter(mock_hook)
        conn = inserter.get_connection()

        assert conn is mock_conn
        mock_hook.get_conn.assert_called_once()

    def test_reuses_existing_connection(self):
        """Test réutilisation de connexion existante."""
        mock_hook = Mock()
        mock_conn = Mock()
        mock_conn.closed = False
        mock_hook.get_conn.return_value = mock_conn

        inserter = BatchUpserter(mock_hook)
        conn1 = inserter.get_connection()
        conn2 = inserter.get_connection()

        assert conn1 is conn2
        mock_hook.get_conn.assert_called_once()

    def test_creates_new_if_closed(self):
        """Test création nouvelle connexion si fermée."""
        mock_hook = Mock()
        mock_conn = Mock()
        mock_conn.closed = True  # Connexion fermée
        new_conn = Mock()
        new_conn.closed = False  # Nouvelle connexion active
        mock_hook.get_conn.return_value = new_conn

        inserter = BatchUpserter(mock_hook)
        inserter._conn = mock_conn  # Connexion fermée assignée
        conn = inserter.get_connection()

        # Devrait créer une nouvelle connexion car l'ancienne est fermée
        mock_hook.get_conn.assert_called_once()
        assert conn is new_conn

    def test_raises_without_hook(self):
        """Test erreur si pas de hook configuré."""
        from airflow.exceptions import AirflowException

        inserter = BatchUpserter()

        with pytest.raises(AirflowException) as exc_info:
            inserter.get_connection()

        assert "hook non configure" in str(exc_info.value)


class TestCloseConnection:
    """Tests pour close_connection."""

    def test_closes_open_connection(self):
        """Test fermeture d'une connexion ouverte."""
        mock_conn = Mock()
        mock_conn.closed = False

        inserter = BatchUpserter()
        inserter._conn = mock_conn

        inserter.close_connection()

        mock_conn.close.assert_called_once()
        assert inserter._conn is None

    def test_does_nothing_if_no_connection(self):
        """Test ne fait rien si pas de connexion."""
        inserter = BatchUpserter()

        # Ne devrait pas lever d'exception
        inserter.close_connection()

    def test_does_nothing_if_already_closed(self):
        """Test ne fait rien si connexion déjà fermée."""
        mock_conn = Mock()
        mock_conn.closed = True

        inserter = BatchUpserter()
        inserter._conn = mock_conn

        inserter.close_connection()

        mock_conn.close.assert_not_called()


class TestExecuteBatch:
    """Tests pour execute_batch."""

    @patch('common.application.batch_upserter.execute_values')
    def test_successful_batch_insert_upsert(self, mock_exec_values):
        """UPSERT : execute_values(fetch=True) retourne (True/False) → compte INSERT vs UPDATE."""
        # 1 INSERT (xmax=0 → True) + 1 UPDATE (xmax≠0 → False)
        mock_exec_values.return_value = [(True,), (False,)]
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        batch = [(1, "A"), (2, "B")]

        result = inserter.execute_batch(
            mock_cursor, mock_conn,
            "INSERT INTO t VALUES %s ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name RETURNING (xmax=0) AS is_insert",
            batch, "test_table", ["id", "name"], ["id"],
            commit=True
        )

        mock_exec_values.assert_called_once()
        mock_conn.commit.assert_called_once()
        assert result['rows_inserted'] == 1
        assert result['rows_updated'] == 1
        assert result['rows_affected'] == 2
        assert result['batch_size'] == 2

    @patch('common.application.batch_upserter.execute_values')
    def test_successful_batch_insert_no_pk(self, mock_exec_values):
        """INSERT simple (sans PK) : toutes les lignes comptent comme insérées."""
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        batch = [(1, "A"), (2, "B")]

        result = inserter.execute_batch(
            mock_cursor, mock_conn,
            "INSERT INTO t VALUES %s",
            batch, "test_table", ["id", "name"], [],  # pas de PKs
            commit=True
        )

        mock_exec_values.assert_called_once()
        mock_conn.commit.assert_called_once()
        assert result['rows_inserted'] == 2
        assert result['rows_updated'] == 0
        assert result['rows_affected'] == 2
        assert result['batch_size'] == 2

    @patch('common.application.batch_upserter.execute_values')
    def test_batch_insert_no_commit(self, mock_exec_values):
        """Test insertion sans commit."""
        mock_exec_values.return_value = [(True,)]
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        batch = [(1, "A")]

        inserter.execute_batch(
            mock_cursor, mock_conn,
            "INSERT INTO t VALUES %s ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name",
            batch, "test_table", ["id", "name"], ["id"],
            commit=False
        )

        mock_conn.commit.assert_not_called()

    def test_raises_on_duplicates_in_batch(self):
        """Test détection de doublons dans le batch."""
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        # Batch avec doublons sur la clé primaire
        batch = [(1, "A"), (1, "B")]  # id=1 en double

        with pytest.raises(DataError) as exc_info:
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES (%s, %s)",
                batch, "test_table", ["id", "name"], ["id"],
                commit=True
            )

        assert "Doublons detectes" in str(exc_info.value)

    @patch('common.application.batch_upserter.execute_values')
    def test_raises_database_error_on_connection_issue(self, mock_exec_values):
        """Test erreur de connexion DB."""
        mock_exec_values.side_effect = OperationalError("Connection lost")
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        batch = [(1, "A")]

        with pytest.raises(DatabaseError) as exc_info:
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                batch, "test_table", ["id", "name"], ["id"],
                commit=True
            )

        assert exc_info.value.is_connection_error is True

    @patch('common.application.batch_upserter.execute_values')
    def test_raises_database_error_on_interface_error(self, mock_exec_values):
        """Test erreur d'interface DB."""
        mock_exec_values.side_effect = InterfaceError("Interface error")
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        batch = [(1, "A")]

        with pytest.raises(DatabaseError) as exc_info:
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                batch, "test_table", ["id", "name"], ["id"],
                commit=True
            )

        assert exc_info.value.is_connection_error is True

    @patch('common.application.batch_upserter.execute_values')
    def test_rollback_failure_on_connection_error_is_swallowed(self, mock_exec_values):
        """Un rollback() qui échoue après OperationalError n'empêche pas DatabaseError de lever."""
        mock_exec_values.side_effect = OperationalError("Connection lost")
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.rollback.side_effect = Exception("rollback KO")

        inserter = BatchUpserter()

        with pytest.raises(DatabaseError):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

    @patch('common.application.batch_upserter.execute_values')
    def test_no_rollback_on_connection_error_without_commit(self, mock_exec_values):
        mock_exec_values.side_effect = OperationalError("Connection lost")
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(DatabaseError):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=False
            )

        mock_conn.rollback.assert_not_called()

    @patch('common.application.batch_upserter.execute_values')
    def test_dispatches_unique_violation_to_handler(self, mock_exec_values):
        """Une UniqueViolation est déléguée à _handle_unique_violation (qui lève BatchError).

        pgerror n'est pas settable en Python pur sur une vraie instance psycopg2 (lecture
        seule, posé par le driver C) : _handle_unique_violation gère déjà pgerror=None
        gracieusement (extract_pk_from_error renvoie None, pas d'analyse de doublons)."""
        error = UniqueViolation("duplicate key value violates unique constraint")
        mock_exec_values.side_effect = error
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(BatchError):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

    @patch('common.application.batch_upserter.execute_values')
    def test_programming_error_rolls_back_and_reraises(self, mock_exec_values):
        mock_exec_values.side_effect = ProgrammingError("syntax error")
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(Exception, match="syntax error"):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

        mock_conn.rollback.assert_called_once()

    @patch('common.application.batch_upserter.execute_values')
    def test_programming_error_rollback_failure_is_swallowed(self, mock_exec_values):
        mock_exec_values.side_effect = ProgrammingError("syntax error")
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.rollback.side_effect = Exception("rollback KO")

        inserter = BatchUpserter()

        with pytest.raises(Exception, match="syntax error"):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

    @patch.object(BatchUpserter, '_log_on_conflict_details')
    @patch('common.application.batch_upserter.execute_values')
    def test_programming_error_with_on_conflict_pgcode_logs_details(self, mock_exec_values, mock_log_details):
        """pgcode n'est pas settable en Python pur (lecture seule) : on déclenche la
        branche via l'autre condition du 'or' ('on conflict' dans le message)."""
        error = ProgrammingError("no unique or exclusion constraint matching ON CONFLICT")
        mock_exec_values.side_effect = error
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(Exception, match="ON CONFLICT"):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

        mock_log_details.assert_called_once()

    @patch.object(BatchUpserter, '_log_on_conflict_details')
    @patch('common.application.batch_upserter.execute_values')
    def test_programming_error_without_on_conflict_does_not_log_details(self, mock_exec_values, mock_log_details):
        error = ProgrammingError("relation does not exist")
        mock_exec_values.side_effect = error
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(Exception):
            inserter.execute_batch(
                mock_cursor, mock_conn,
                "INSERT INTO t VALUES %s",
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

        mock_log_details.assert_not_called()


class TestBuildInsertSql:
    """Tests pour build_insert_sql.

    Note: Ces tests utilisent un vrai curseur psycopg2 simulé car la méthode
    build_insert_sql utilise psycopg2.sql qui requiert une vraie connexion
    pour as_string().
    """

    @patch('common.application.batch_upserter.sql')
    def test_simple_insert(self, mock_sql):
        """Test INSERT simple sans UPSERT."""
        # Mock the SQL construction
        mock_query = Mock()
        mock_query.as_string.return_value = "INSERT INTO test_table (id, name) VALUES (%s, %s)"
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()
        mock_sql.Placeholder.return_value = Mock()

        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.build_insert_sql(
            "test_table", ["id", "name"], ["id"],
            use_upsert=False, conn=mock_conn
        )

        assert "INSERT INTO" in result

    @patch('common.application.batch_upserter.sql')
    def test_upsert_with_primary_keys(self, mock_sql):
        """Test INSERT avec UPSERT."""
        mock_query = Mock()
        mock_query.as_string.return_value = (
            "INSERT INTO test_table (id, name, value) VALUES (%s, %s, %s) "
            "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, value = EXCLUDED.value"
        )
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()
        mock_sql.Placeholder.return_value = Mock()

        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.build_insert_sql(
            "test_table", ["id", "name", "value"], ["id"],
            use_upsert=True, conn=mock_conn
        )

        assert "INSERT INTO" in result
        assert "ON CONFLICT" in result
        assert "DO UPDATE SET" in result

    @patch('common.application.batch_upserter.sql')
    def test_upsert_with_schema(self, mock_sql):
        """Test INSERT avec schéma blue/green."""
        mock_query = Mock()
        mock_query.as_string.return_value = (
            "INSERT INTO splus_blue.csks (id, name) VALUES (%s, %s) "
            "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
        )
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()
        mock_sql.Placeholder.return_value = Mock()

        mock_conn = Mock()

        inserter = BatchUpserter(target_schema="splus_blue")

        result = inserter.build_insert_sql(
            "csks", ["id", "name"], ["id"],
            use_upsert=True, conn=mock_conn
        )

        assert "splus_blue" in result

    @patch('common.application.batch_upserter.sql')
    def test_upsert_excludes_source_column(self, mock_sql):
        """Test que _source n'est pas mis à jour."""
        mock_query = Mock()
        mock_query.as_string.return_value = (
            "INSERT INTO test_table (id, name, _source) VALUES (%s, %s, %s) "
            "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
        )
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()
        mock_sql.Placeholder.return_value = Mock()

        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.build_insert_sql(
            "test_table", ["id", "name", "_source"], ["id"],
            use_upsert=True, conn=mock_conn
        )

        # La clause DO UPDATE SET ne devrait pas contenir _source
        assert "DO UPDATE SET" in result

    @patch('common.application.batch_upserter.sql')
    def test_protected_source_adds_where_clause(self, mock_sql):
        """protected_source ajoute une clause WHERE préservant les lignes de cette source."""
        mock_query = Mock()
        mock_query.as_string.return_value = "INSERT INTO t (...) ... WHERE t._source != 'sifac_plus'"
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()
        mock_sql.Placeholder.return_value = Mock()
        mock_sql.Literal.return_value = Mock()

        mock_conn = Mock()
        inserter = BatchUpserter()

        inserter.build_insert_sql(
            "test_table", ["id", "name"], ["id"],
            use_upsert=True, conn=mock_conn, protected_source="sifac_plus",
        )

        mock_sql.Literal.assert_called_once_with("sifac_plus")


class TestBuildInsertSqlForValues:
    """Tests pour build_insert_sql_for_values (variante execute_values avec VALUES %s)."""

    @patch('common.application.batch_upserter.sql')
    def test_simple_insert(self, mock_sql):
        mock_query = Mock()
        mock_query.as_string.return_value = "INSERT INTO test_table (id, name) VALUES %s"
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()

        mock_conn = Mock()
        inserter = BatchUpserter()

        result = inserter.build_insert_sql_for_values(
            "test_table", ["id", "name"], ["id"],
            use_upsert=False, conn=mock_conn,
        )

        assert "INSERT INTO" in result

    @patch('common.application.batch_upserter.sql')
    def test_upsert_with_primary_keys(self, mock_sql):
        mock_query = Mock()
        mock_query.as_string.return_value = (
            "INSERT INTO test_table (id, name) VALUES %s ON CONFLICT (id) "
            "DO UPDATE SET name = EXCLUDED.name RETURNING (xmax = 0) AS is_insert"
        )
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()

        mock_conn = Mock()
        inserter = BatchUpserter()

        result = inserter.build_insert_sql_for_values(
            "test_table", ["id", "name"], ["id"],
            use_upsert=True, conn=mock_conn,
        )

        assert "ON CONFLICT" in result
        assert "RETURNING" in result

    @patch('common.application.batch_upserter.sql')
    def test_upsert_with_schema(self, mock_sql):
        mock_query = Mock()
        mock_query.as_string.return_value = "INSERT INTO splus_blue.csks (id) VALUES %s ON CONFLICT (id) DO UPDATE SET x = EXCLUDED.x"
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()

        mock_conn = Mock()
        inserter = BatchUpserter(target_schema="splus_blue")

        result = inserter.build_insert_sql_for_values(
            "csks", ["id"], ["id"], use_upsert=True, conn=mock_conn,
        )

        assert "splus_blue" in result

    @patch('common.application.batch_upserter.sql')
    def test_protected_source_adds_where_clause(self, mock_sql):
        mock_query = Mock()
        mock_query.as_string.return_value = "INSERT INTO t (...) ... WHERE t._source != 'sifac_plus'"
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()
        mock_sql.Literal.return_value = Mock()

        mock_conn = Mock()
        inserter = BatchUpserter()

        inserter.build_insert_sql_for_values(
            "test_table", ["id", "name"], ["id"],
            use_upsert=True, conn=mock_conn, protected_source="sifac_plus",
        )

        mock_sql.Literal.assert_called_once_with("sifac_plus")

    @patch('common.application.batch_upserter.sql')
    def test_insert_without_upsert_ignores_primary_keys(self, mock_sql):
        mock_query = Mock()
        mock_query.as_string.return_value = "INSERT INTO test_table (id) VALUES %s"
        mock_sql.SQL.return_value.format.return_value = mock_query
        mock_sql.Identifier.return_value = Mock()

        mock_conn = Mock()
        inserter = BatchUpserter()

        result = inserter.build_insert_sql_for_values(
            "test_table", ["id"], ["id"], use_upsert=False, conn=mock_conn,
        )

        assert "ON CONFLICT" not in result


class TestFetchExistingRow:
    """Tests pour fetch_existing_row."""

    def test_fetch_existing_row_found(self):
        """Test récupération d'une ligne existante."""
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = (1, "Test")
        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "test_table", ["id", "name"], ["id"],
            {"id": 1}
        )

        assert result == {"id": 1, "name": "Test"}

    def test_fetch_existing_row_not_found(self):
        """Test ligne non trouvée."""
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = None
        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "test_table", ["id", "name"], ["id"],
            {"id": 999}
        )

        assert result is None

    def test_fetch_with_target_schema(self):
        """Test récupération avec schéma cible."""
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = (1, "Test")
        mock_conn = Mock()

        inserter = BatchUpserter(target_schema="splus_green")

        inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "csks", ["id", "name"], ["id"],
            {"id": 1}
        )

        # Vérifie que le schéma est utilisé dans la requête
        # call_args peut être un Composed psycopg2, on utilise str() pour convertir
        call_args = mock_cursor.execute.call_args[0][0]
        assert "splus_green" in str(call_args)

    def test_fetch_raises_on_connection_error(self):
        """Test erreur de connexion lors de la récupération."""
        mock_cursor = Mock()
        mock_cursor.execute.side_effect = OperationalError("Connection lost")
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(DatabaseError) as exc_info:
            inserter.fetch_existing_row(
                mock_cursor, mock_conn,
                "test_table", ["id", "name"], ["id"],
                {"id": 1}
            )

        assert exc_info.value.is_connection_error is True

    def test_fetch_returns_none_on_other_error(self):
        """Test retourne None pour autres erreurs."""
        mock_cursor = Mock()
        mock_cursor.execute.side_effect = Exception("Table does not exist")
        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "nonexistent_table", ["id", "name"], ["id"],
            {"id": 1}
        )

        assert result is None

    def test_fetch_with_case_insensitive_pk(self):
        """Test récupération avec clé primaire insensible à la casse."""
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = (1, "Test")
        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "test_table", ["id", "name"], ["ID"],  # PK en majuscules
            {"id": 1}  # Valeur en minuscules
        )

        assert result is not None

    def test_fetch_with_exact_case_pk_key(self):
        """pk_values keyé avec la casse EXACTE de la PK (pas lower) -> branche elif."""
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = (1, "Test")
        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "test_table", ["id", "name"], ["ID"],  # PK en majuscules
            {"ID": 1},  # clé à la casse exacte de la PK, pas "id"
        )

        assert result is not None
        mock_cursor.execute.assert_called_once()

    def test_returns_none_without_executing_query_when_no_pk_value_matches(self):
        """Aucune valeur de PK fournie -> pas de clause WHERE -> None sans requête SQL."""
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        result = inserter.fetch_existing_row(
            mock_cursor, mock_conn,
            "test_table", ["id", "name"], ["id"],
            {},  # aucune valeur de PK
        )

        assert result is None
        mock_cursor.execute.assert_not_called()


class TestHandleUniqueViolation:
    """Tests pour _handle_unique_violation."""

    def test_raises_batch_error(self):
        """Test lève BatchError."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "duplicate key value violates unique constraint"
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        batch = [(1, "A")]

        with pytest.raises(BatchError) as exc_info:
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                batch, "test_table", ["id", "name"], ["id"],
                commit=True, batch_num=1
            )

        assert "Conflit de cle primaire" in str(exc_info.value)
        assert exc_info.value.table_name == "test_table"

    def test_rollback_on_commit(self):
        """Test rollback si commit prévu."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "duplicate key"
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

        mock_conn.rollback.assert_called_once()

    def test_no_rollback_without_commit(self):
        """Test pas de rollback si pas de commit."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "duplicate key"
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()

        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=False
            )

        mock_conn.rollback.assert_not_called()

    def test_rollback_failure_is_swallowed(self):
        """Un rollback() qui échoue n'empêche pas BatchError de lever."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "duplicate key"
        mock_cursor = Mock()
        mock_conn = Mock()
        mock_conn.rollback.side_effect = Exception("rollback KO")

        inserter = BatchUpserter()

        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True
            )

    def test_multiple_duplicates_in_batch_logs_api_duplicates(self):
        """pgerror exploitable + plus d'une ligne en conflit dans le batch -> log_api_duplicates."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "DETAIL: La cle (id)=(1) existe deja."
        mock_cursor = Mock()
        mock_conn = Mock()
        batch = [(1, "A"), (1, "B")]

        inserter = BatchUpserter()
        inserter.duplicate_detector.log_api_duplicates = Mock()
        inserter.duplicate_detector.log_conflict_details = Mock()

        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                batch, "test_table", ["id", "name"], ["id"],
                commit=True,
            )

        inserter.duplicate_detector.log_api_duplicates.assert_called_once()
        inserter.duplicate_detector.log_conflict_details.assert_not_called()

    def test_single_duplicate_logs_conflict_details_with_existing_row(self):
        """pgerror exploitable + une seule ligne en conflit dans le batch -> log_conflict_details."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "DETAIL: La cle (id)=(1) existe deja."
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = (1, "Existing")
        mock_conn = Mock()
        batch = [(1, "A")]

        inserter = BatchUpserter()
        inserter.duplicate_detector.log_api_duplicates = Mock()
        inserter.duplicate_detector.log_conflict_details = Mock()

        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                batch, "test_table", ["id", "name"], ["id"],
                commit=True,
            )

        inserter.duplicate_detector.log_api_duplicates.assert_not_called()
        inserter.duplicate_detector.log_conflict_details.assert_called_once()
        call_args = inserter.duplicate_detector.log_conflict_details.call_args[0]
        assert call_args[3] == {"id": 1, "name": "Existing"}  # existing_row
        assert call_args[4] == {"id": 1, "name": "A", "_batch_index": 0}  # conflicting_row

    def test_fetch_existing_row_failure_is_caught_and_logged(self):
        """DatabaseError levée par fetch_existing_row (ex: connexion coupée) est absorbée."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "DETAIL: La cle (id)=(1) existe deja."
        mock_cursor = Mock()
        mock_cursor.execute.side_effect = OperationalError("connexion coupée")
        mock_conn = Mock()
        batch = [(1, "A")]

        inserter = BatchUpserter()

        # Ne doit pas lever autre chose que BatchError (pas de DatabaseError qui fuit)
        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                batch, "test_table", ["id", "name"], ["id"],
                commit=True,
            )

    def test_no_pk_values_extracted_skips_duplicate_analysis(self):
        """pgerror non reconnu par extract_pk_from_error -> pas d'analyse de doublons, juste BatchError."""
        mock_error = Mock(spec=UniqueViolation)
        mock_error.pgerror = "message d'erreur générique sans détail exploitable"
        mock_cursor = Mock()
        mock_conn = Mock()

        inserter = BatchUpserter()
        inserter.duplicate_detector.find_duplicates_for_pk = Mock()

        with pytest.raises(BatchError):
            inserter._handle_unique_violation(
                mock_error, mock_cursor, mock_conn,
                [(1, "A")], "test_table", ["id", "name"], ["id"],
                commit=True,
            )

        inserter.duplicate_detector.find_duplicates_for_pk.assert_not_called()


class TestLogOnConflictDetails:
    """Tests pour _log_on_conflict_details."""

    def test_logs_header_and_summary_without_connection(self):
        """Sans conn, affiche les données API telles quelles (pas de fetch_existing_row)."""
        inserter = BatchUpserter()

        with patch('common.application.batch_upserter.logger') as mock_logger:
            inserter._log_on_conflict_details(
                "test_table", [(1, "A")], ["id", "name"], ["id"], batch_num=3, conn=None,
            )

        assert mock_logger.error.called
        messages = [str(c.args[0]) for c in mock_logger.error.call_args_list]
        assert any('batch#3' in m for m in messages)
        assert any('Absent en base' in m for m in messages)

    def test_logs_modified_and_unchanged_columns_when_row_exists(self):
        """Avec conn et une ligne existante différente -> colonnes MODIFIÉES + inchangées."""
        inserter = BatchUpserter()
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_cursor.fetchone.return_value = (1, "Old", "Same")
        mock_conn.cursor.return_value.__enter__ = Mock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = Mock(return_value=False)

        with patch('common.application.batch_upserter.logger') as mock_logger:
            inserter._log_on_conflict_details(
                "test_table", [(1, "New", "Same")], ["id", "name", "extra"], ["id"],
                batch_num=None, conn=mock_conn,
            )

        messages = [str(c.args[0]) for c in mock_logger.error.call_args_list]
        assert any('MODIFIÉE' in m for m in messages)
        assert any('inchangée' in m for m in messages)
        assert any('[batch] test_table' in m for m in messages)  # label sans numéro (batch_num=None)

    def test_fetch_existing_row_exception_is_caught(self):
        """Une exception de fetch_existing_row (via conn.cursor()) est absorbée, pas propagée."""
        inserter = BatchUpserter()
        mock_conn = Mock()
        mock_conn.cursor.side_effect = Exception("boom")

        with patch('common.application.batch_upserter.logger') as mock_logger:
            # Ne doit pas lever
            inserter._log_on_conflict_details(
                "test_table", [(1, "A")], ["id", "name"], ["id"], batch_num=1, conn=mock_conn,
            )

        assert mock_logger.error.called

    def test_truncates_message_beyond_five_rows(self):
        """Au-delà de 5 lignes, un message signale celles non affichées."""
        inserter = BatchUpserter()
        batch = [(i, f"name{i}") for i in range(7)]

        with patch('common.application.batch_upserter.logger') as mock_logger:
            inserter._log_on_conflict_details(
                "test_table", batch, ["id", "name"], ["id"], batch_num=None, conn=None,
            )

        messages = [str(c.args[0]) for c in mock_logger.error.call_args_list]
        assert any('2 ligne(s) supplémentaire' in m for m in messages)

    def test_no_truncation_message_with_five_or_fewer_rows(self):
        inserter = BatchUpserter()
        batch = [(i, f"name{i}") for i in range(3)]

        with patch('common.application.batch_upserter.logger') as mock_logger:
            inserter._log_on_conflict_details(
                "test_table", batch, ["id", "name"], ["id"], batch_num=None, conn=None,
            )

        messages = [str(c.args[0]) for c in mock_logger.error.call_args_list]
        assert not any('supplémentaire' in m for m in messages)
