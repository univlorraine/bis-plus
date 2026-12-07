"""
Tests unitaires pour TableConfigManager
"""
import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone


def make_manager(mock_hook=None):
    from common.application.table_config_manager import TableConfigManager
    if mock_hook is None:
        mock_hook = MagicMock()
    return TableConfigManager(postgres_hook=mock_hook), mock_hook


class TestTableConfigManagerGetTablesConfig:
    """Tests pour get_tables_config"""

    def test_get_tables_config_returns_list(self):
        """Retourne la liste des tables depuis la BDD"""
        manager, hook = make_manager()
        hook.get_records.return_value = [
            ('CSKS', True, 'BUKRS,KOSTL', '', 'fp_api', 'fp_local'),
            ('COBK', True, '', '', '', ''),
        ]

        result = manager.get_tables_config()

        assert len(result) == 2
        assert result[0]['table_name'] == 'CSKS'
        assert result[0]['enable'] is True
        assert result[0]['primary_key'] == 'BUKRS,KOSTL'
        assert result[0]['fingerprint_API'] == 'fp_api'
        assert result[0]['fingerprint_local'] == 'fp_local'
        assert 'last_import' not in result[0]

    def test_get_tables_config_empty(self):
        """Retourne liste vide si aucune table"""
        manager, hook = make_manager()
        hook.get_records.return_value = []

        result = manager.get_tables_config()

        assert result == []

    def test_get_tables_config_raises_on_db_error(self):
        """Propagation de l'exception si erreur BDD"""
        manager, hook = make_manager()
        hook.get_records.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.get_tables_config()


class TestTableConfigManagerGetTableMetadata:
    """Tests pour get_table_metadata"""

    def test_get_table_metadata_found(self):
        """Retourne le dict d'une table existante"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS', True, 'BUKRS,KOSTL', 'AEDAT', 'fp_api', 'fp_local')

        result = manager.get_table_metadata('CSKS')

        assert result is not None
        assert result['table_name'] == 'CSKS'
        assert result['primary_key'] == 'BUKRS,KOSTL'
        assert result['delta'] == 'AEDAT'
        assert 'last_import' not in result

    def test_get_table_metadata_uppercase(self):
        """Cherche en majuscules"""
        manager, hook = make_manager()
        hook.get_first.return_value = None

        result = manager.get_table_metadata('csks')

        hook.get_first.assert_called_once()
        call_args = hook.get_first.call_args
        assert call_args[1]['parameters'] == ('CSKS',)

    def test_get_table_metadata_not_found(self):
        """Retourne None si table non trouvée"""
        manager, hook = make_manager()
        hook.get_first.return_value = None

        result = manager.get_table_metadata('UNKNOWN')

        assert result is None

    def test_get_table_metadata_returns_none_on_error(self):
        """Retourne None en cas d'erreur BDD"""
        manager, hook = make_manager()
        hook.get_first.side_effect = Exception("DB error")

        result = manager.get_table_metadata('CSKS')

        assert result is None


class TestTableConfigManagerSaveTablesConfig:
    """Tests pour save_tables_config"""

    @patch('common.application.table_config_manager.execute_values')
    def test_save_tables_config_batch(self, mock_execute_values):
        """UPDATE batch de plusieurs tables via execute_values"""
        manager, hook = make_manager()
        tables = [
            {'table_name': 'CSKS', 'fingerprint_API': 'fp1', 'fingerprint_local': 'fp2', 'primary_key': 'BUKRS,KOSTL'},
            {'table_name': 'COBK', 'fingerprint_API': 'fp3', 'fingerprint_local': 'fp4', 'primary_key': ''},
        ]

        manager.save_tables_config(tables)

        # Un seul appel batch pour les 2 tables
        mock_execute_values.assert_called_once()
        call_args = mock_execute_values.call_args
        rows = call_args[0][2]  # 3ème arg positionnel = rows
        assert len(rows) == 2
        hook.get_conn.return_value.commit.assert_called_once()

    def test_save_tables_config_empty_list(self):
        """Aucun appel si liste vide"""
        manager, hook = make_manager()

        manager.save_tables_config([])

        hook.get_conn.assert_not_called()

    @patch('common.application.table_config_manager.execute_values')
    def test_save_tables_config_raises_on_error(self, mock_execute_values):
        """Propagation de l'exception si erreur BDD"""
        manager, hook = make_manager()
        mock_execute_values.side_effect = Exception("DB error")

        tables = [
            {'table_name': 'CSKS', 'fingerprint_API': '', 'fingerprint_local': '', 'primary_key': ''},
        ]

        with pytest.raises(Exception, match="DB error"):
            manager.save_tables_config(tables)

    def test_save_tables_config_skips_empty_name(self):
        """Tables sans nom ignorées"""
        manager, hook = make_manager()
        tables = [
            {'table_name': '', 'fingerprint_API': '', 'fingerprint_local': '', 'primary_key': ''},
        ]

        manager.save_tables_config(tables)

        hook.run.assert_not_called()


class TestTableConfigManagerSavePrimaryKeys:
    """Tests pour save_primary_keys"""

    def test_save_primary_keys(self):
        """Sauvegarde les PKs d'une table"""
        manager, hook = make_manager()

        manager.save_primary_keys('CSKS', 'BUKRS,KOSTL')

        hook.run.assert_called_once()
        call_args = hook.run.call_args
        assert call_args[1]['parameters'] == ('BUKRS,KOSTL', 'CSKS')

    def test_save_primary_keys_does_not_raise_on_db_error(self):
        manager, hook = make_manager()
        hook.run.side_effect = Exception("DB error")

        # Ne doit pas lever (erreur seulement loggée)
        manager.save_primary_keys('CSKS', 'BUKRS')

    def test_save_primary_keys_uppercase(self):
        """table_name converti en majuscules"""
        manager, hook = make_manager()

        manager.save_primary_keys('csks', 'BUKRS,KOSTL')

        call_args = hook.run.call_args
        assert call_args[1]['parameters'][1] == 'CSKS'


class TestTableConfigManagerResetTableMetadata:
    """Tests pour reset_table_metadata"""

    def test_reset_table_metadata_success(self):
        """Réinitialise fingerprints uniquement (plus de last_import)"""
        manager, hook = make_manager()

        result = manager.reset_table_metadata('CSKS')

        assert result is True
        hook.run.assert_called_once()
        call_args = hook.run.call_args
        assert call_args[1]['parameters'] == ('CSKS',)

    def test_reset_table_metadata_returns_false_on_error(self):
        """Retourne False si erreur BDD"""
        manager, hook = make_manager()
        hook.run.side_effect = Exception("DB error")

        result = manager.reset_table_metadata('CSKS')

        assert result is False


class TestTableConfigManagerRowToDict:
    """Tests pour _row_to_dict"""

    def test_row_to_dict_basic(self):
        """Conversion de base sans champs null"""
        from common.application.table_config_manager import TableConfigManager

        row = ('CSKS', True, 'BUKRS', 'AEDAT', 'fp_api', 'fp_local')
        result = TableConfigManager._row_to_dict(row)

        assert result['table_name'] == 'CSKS'
        assert result['enable'] is True
        assert result['primary_key'] == 'BUKRS'
        assert result['delta'] == 'AEDAT'
        assert result['fingerprint_API'] == 'fp_api'
        assert result['fingerprint_local'] == 'fp_local'
        assert 'last_import' not in result

    def test_row_to_dict_none_fields_become_empty(self):
        """primary_key, delta, fingerprints à None → chaîne vide"""
        from common.application.table_config_manager import TableConfigManager

        row = ('CSKS', True, None, None, None, None)
        result = TableConfigManager._row_to_dict(row)

        assert result['primary_key'] == ''
        assert result['delta'] == ''
        assert result['fingerprint_API'] == ''
        assert result['fingerprint_local'] == ''

    def test_row_to_dict_includes_ecc_query(self):
        """ecc_query présent (8ème colonne) est remonté tel quel"""
        from common.application.table_config_manager import TableConfigManager

        row = ('CSKS', True, 'BUKRS', 'AEDAT', 'fp_api', 'fp_local', 'ready', 'SELECT * FROM t')
        result = TableConfigManager._row_to_dict(row)

        assert result['ecc_query'] == 'SELECT * FROM t'

    def test_row_to_dict_ecc_query_absent_defaults_none(self):
        """Ligne sans ecc_query (6 colonnes, ancien format) → None, pas d'erreur"""
        from common.application.table_config_manager import TableConfigManager

        row = ('CSKS', True, 'BUKRS', 'AEDAT', 'fp_api', 'fp_local')
        result = TableConfigManager._row_to_dict(row)

        assert result['ecc_query'] is None


class TestTableConfigManagerRemoveTable:
    """Tests pour remove_table"""

    def test_remove_table_found(self):
        """Retire une table existante, retourne True"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS',)

        result = manager.remove_table('csks')

        assert result is True
        hook.get_first.assert_called_once()
        assert hook.get_first.call_args[1]['parameters'] == ('CSKS',)

    def test_remove_table_not_found(self):
        """Table absente : retourne False, pas d'exception"""
        manager, hook = make_manager()
        hook.get_first.return_value = None

        result = manager.remove_table('UNKNOWN')

        assert result is False

    def test_remove_table_raises_on_db_error(self):
        """Propagation de l'exception si erreur BDD"""
        manager, hook = make_manager()
        hook.get_first.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.remove_table('CSKS')


class TestTableConfigManagerSetEnabled:
    """Tests pour set_enabled"""

    def test_set_enabled_true(self):
        """Active une table"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS',)

        result = manager.set_enabled('csks', True)

        assert result is True
        assert hook.get_first.call_args[1]['parameters'] == (True, 'CSKS')

    def test_set_enabled_false(self):
        """Désactive une table"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS',)

        result = manager.set_enabled('CSKS', False)

        assert result is True
        assert hook.get_first.call_args[1]['parameters'] == (False, 'CSKS')

    def test_set_enabled_not_found(self):
        """Table absente : retourne False"""
        manager, hook = make_manager()
        hook.get_first.return_value = None

        result = manager.set_enabled('UNKNOWN', True)

        assert result is False


class TestTableConfigManagerSaveAdvancedConfig:
    """Tests pour save_advanced_config"""

    def test_updates_only_provided_fields(self):
        """Seuls les champs non-None apparaissent dans le SET"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS',)

        result = manager.save_advanced_config('csks', primary_key='BUKRS,KOSTL')

        assert result is True
        call_args = hook.get_first.call_args
        sql = call_args[0][0]
        assert 'primary_key = %s' in sql
        assert 'delta = %s' not in sql
        assert 'ecc_query = %s' not in sql
        assert call_args[1]['parameters'] == ('BUKRS,KOSTL', 'CSKS')

    def test_updates_all_three_fields(self):
        """Les trois champs ensemble génèrent un seul UPDATE"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS',)

        manager.save_advanced_config(
            'CSKS', primary_key='BUKRS', delta='AEDAT', ecc_query='SELECT 1'
        )

        call_args = hook.get_first.call_args
        assert call_args[1]['parameters'] == ('BUKRS', 'AEDAT', 'SELECT 1', 'CSKS')

    def test_no_fields_provided_checks_existence(self):
        """Aucun champ fourni : ne fait pas d'UPDATE, vérifie juste l'existence"""
        manager, hook = make_manager()
        hook.get_first.return_value = ('CSKS', True, '', '', '', '', 'ready', None)

        result = manager.save_advanced_config('CSKS')

        assert result is True
        hook.run.assert_not_called()

    def test_not_found(self):
        """Table absente : retourne False"""
        manager, hook = make_manager()
        hook.get_first.return_value = None

        result = manager.save_advanced_config('UNKNOWN', primary_key='X')

        assert result is False

    def test_raises_on_db_error(self):
        manager, hook = make_manager()
        hook.get_first.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.save_advanced_config('CSKS', primary_key='X')


class TestTableConfigManagerSetEnabledError:
    def test_set_enabled_raises_on_db_error(self):
        manager, hook = make_manager()
        hook.get_first.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.set_enabled('CSKS', True)


class TestTableConfigManagerRegisterTables:
    """Tests pour register_tables (idempotent, ON CONFLICT DO NOTHING)."""

    def test_returns_empty_list_when_no_valid_names(self):
        manager, hook = make_manager()

        result = manager.register_tables(['', '   '])

        assert result == []
        hook.get_conn.assert_not_called()

    def test_returns_empty_list_when_all_already_exist(self):
        manager, hook = make_manager()
        hook.get_records.return_value = [('CSKS', True, '', '', '', '')]

        result = manager.register_tables(['csks'])

        assert result == []
        hook.get_conn.assert_not_called()

    @patch('common.application.table_config_manager.execute_values')
    def test_inserts_only_new_tables(self, mock_execute_values):
        manager, hook = make_manager()
        hook.get_records.return_value = [('CSKS', True, '', '', '', '')]

        result = manager.register_tables(['csks', 'lfa1', ' prps '])

        assert result == ['LFA1', 'PRPS']
        mock_execute_values.assert_called_once()
        inserted_rows = mock_execute_values.call_args[0][2]
        assert set(inserted_rows) == {('LFA1', True), ('PRPS', True)}
        hook.get_conn.return_value.commit.assert_called_once()

    @patch('common.application.table_config_manager.execute_values')
    def test_uses_provided_enabled_flag(self, mock_execute_values):
        manager, hook = make_manager()
        hook.get_records.return_value = []

        manager.register_tables(['csks'], enabled=False)

        inserted_rows = mock_execute_values.call_args[0][2]
        assert inserted_rows == [('CSKS', False)]

    @patch('common.application.table_config_manager.execute_values')
    def test_raises_on_db_error(self, mock_execute_values):
        manager, hook = make_manager()
        hook.get_records.return_value = []
        mock_execute_values.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.register_tables(['csks'])

    def test_deduplicates_and_sorts_input_names(self):
        manager, hook = make_manager()
        hook.get_records.return_value = [('CSKS', True, '', '', '', '')]

        with patch('common.application.table_config_manager.execute_values') as mock_execute_values:
            manager.register_tables(['prps', 'csks', 'PRPS'])

        inserted_rows = mock_execute_values.call_args[0][2]
        assert inserted_rows == [('PRPS', True)]


class TestTableConfigManagerSaveSetupResult:
    def test_saves_fingerprints_and_primary_keys(self):
        manager, hook = make_manager()

        manager.save_setup_result('csks', 'fp_api', 'fp_local', 'BUKRS,KOSTL')

        hook.run.assert_called_once()
        params = hook.run.call_args[1]['parameters']
        assert params == ('fp_api', 'fp_local', 'BUKRS,KOSTL', 'CSKS')

    def test_raises_on_db_error(self):
        manager, hook = make_manager()
        hook.run.side_effect = Exception("DB error")

        with pytest.raises(Exception, match="DB error"):
            manager.save_setup_result('csks', 'a', 'b', 'c')


class TestTableConfigManagerSetSetupStatus:
    def test_updates_status(self):
        manager, hook = make_manager()

        manager.set_setup_status('csks', 'blocked')

        hook.run.assert_called_once()
        params = hook.run.call_args[1]['parameters']
        assert params == ('blocked', 'CSKS')

    def test_does_not_raise_on_db_error(self):
        manager, hook = make_manager()
        hook.run.side_effect = Exception("DB error")

        # Ne doit pas lever (erreur seulement loggée)
        manager.set_setup_status('csks', 'blocked')
