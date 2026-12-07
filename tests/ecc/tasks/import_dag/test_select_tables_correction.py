# tests/ecc/tasks/import_dag/test_select_tables_correction.py
"""Tests unitaires pour la task select_tables_correction (ECC)."""
from unittest.mock import patch

import pytest
from airflow.exceptions import AirflowException

from ecc.infrastructure.config.settings import ECCDefaults

MODULE = 'ecc.tasks.import_dag.select_tables_correction'


def _tables_fn():
    from ecc.tasks.import_dag.select_tables_correction import select_tables_correction
    return select_tables_correction.function()


def _make_config(rows):
    """rows: liste de (table_name, ecc_query, primary_key, enable)."""
    return [
        {'table_name': n, 'ecc_query': q, 'primary_key': pk, 'enable': enable}
        for n, q, pk, enable in rows
    ]


class TestSelectTablesCorrectionSchemaResolution:
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_targets_canonical_inactive_schema_when_it_exists(
        self, mock_require, MockBGM, MockTCM
    ):
        mock_require.return_value = ['csks']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.side_effect = lambda s: s == 'splus_blue'
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', 'c_mandt', True)]
        )

        result = _tables_fn()

        assert all(r['target_schema'] == 'splus_blue' for r in result)
        bgm.get_active_schema.assert_not_called()

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_falls_back_to_offline_schema_when_canonical_absent(
        self, mock_require, MockBGM, MockTCM
    ):
        mock_require.return_value = ['csks']
        MockBGM.OFFLINE_SUFFIX = '_offline'  # classe mockée : accédé directement sur la classe en source
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.side_effect = lambda s: s == 'splus_blue_offline'
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', 'c_mandt', True)]
        )

        result = _tables_fn()

        assert all(r['target_schema'] == 'splus_blue_offline' for r in result)
        bgm.get_active_schema.assert_not_called()

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_uses_active_and_inactive_schemas_when_neither_exists(
        self, mock_require, MockBGM, MockTCM
    ):
        """Ni le schéma inactif canonique ni son offline n'existent -> fallback
        sur [actif, inactif] (inactif=None filtré)."""
        mock_require.return_value = ['csks']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = False
        bgm.get_active_schema.return_value = 'splus_green'
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', 'c_mandt', True)]
        )

        result = _tables_fn()

        schemas_used = {r['target_schema'] for r in result}
        assert schemas_used == {'splus_green'}


class TestSelectTablesCorrectionFiltering:
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_filters_to_selected_tables_case_insensitive(self, mock_require, MockBGM, MockTCM):
        mock_require.return_value = ['CSKS']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = True
        MockTCM.return_value.get_tables_config.return_value = _make_config([
            ('csks', 'SELECT * FROM csks', 'c_mandt', True),
            ('prps', 'SELECT * FROM prps', 'c_mandt', True),
        ])

        result = _tables_fn()

        assert len(result) == 1
        assert result[0]['table_name'] == 'csks'

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_excludes_disabled_tables(self, mock_require, MockBGM, MockTCM):
        mock_require.return_value = ['csks']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = True
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', 'c_mandt', False)]  # désactivée
        )

        with pytest.raises(AirflowException, match="inconnues ou sans ecc_query"):
            _tables_fn()

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_excludes_tables_without_ecc_query(self, mock_require, MockBGM, MockTCM):
        mock_require.return_value = ['csks']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = True
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', '', 'c_mandt', True)]  # ecc_query vide
        )

        with pytest.raises(AirflowException, match="inconnues ou sans ecc_query"):
            _tables_fn()

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_raises_on_unknown_selected_table(self, mock_require, MockBGM, MockTCM):
        mock_require.return_value = ['inconnue']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = True
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', 'c_mandt', True)]
        )

        with pytest.raises(AirflowException, match="inconnue"):
            _tables_fn()


class TestSelectTablesCorrectionOutputShape:
    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_output_has_expected_shape_and_parses_primary_keys(self, mock_require, MockBGM, MockTCM):
        mock_require.return_value = ['csks']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = True
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', ' c_mandt , c_kostl ', True)]
        )

        result = _tables_fn()

        assert len(result) == 1
        entry = result[0]
        assert entry == {
            'table_name': 'csks',
            'ecc_query': 'SELECT * FROM csks',
            'primary_keys': ['c_mandt', 'c_kostl'],
            'target_schema': 'splus_blue',
            'source': ECCDefaults.SOURCE_NAME,
            'protected_source': ECCDefaults.PROTECTED_SOURCE,
        }

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_multiple_tables_produce_one_entry_each(self, mock_require, MockBGM, MockTCM):
        mock_require.return_value = ['csks', 'prps']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = True
        MockTCM.return_value.get_tables_config.return_value = _make_config([
            ('csks', 'SELECT * FROM csks', 'c_mandt', True),
            ('prps', 'SELECT * FROM prps', 'c_mandt', True),
        ])

        result = _tables_fn()

        assert {r['table_name'] for r in result} == {'csks', 'prps'}
        assert len(result) == 2

    @patch(f'{MODULE}.TableConfigManager')
    @patch(f'{MODULE}.BlueGreenManager')
    @patch(f'{MODULE}.require_selected_tables')
    def test_produces_one_entry_per_table_per_schema_when_no_inactive(
        self, mock_require, MockBGM, MockTCM
    ):
        """Fallback [actif, inactif] avec inactif=None réellement présent (schema_exists
        toujours False) : une seule entrée par table (inactif filtré car falsy)."""
        mock_require.return_value = ['csks']
        bgm = MockBGM.return_value
        bgm.get_target_schema.return_value = 'splus_blue'
        bgm.schema_exists.return_value = False
        bgm.get_active_schema.return_value = 'splus_green'
        MockTCM.return_value.get_tables_config.return_value = _make_config(
            [('csks', 'SELECT * FROM csks', 'c_mandt', True)]
        )

        result = _tables_fn()

        assert len(result) == 1
