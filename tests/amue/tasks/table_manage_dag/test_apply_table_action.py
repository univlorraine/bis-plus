"""Tests pour la task apply_table_action (amue_table_manage)."""
import pytest
from unittest.mock import MagicMock, patch


def _ctx(**params):
    return {'params': params}


class TestApplyTableActionRemove:
    """Tests pour action=remove, incluant la confirmation obligatoire."""

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_remove_with_correct_confirmation(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.remove_table.return_value = True
        mock_mgr_cls.return_value = mgr

        result = apply_table_action.function(
            **_ctx(table='csks', action='remove', confirm_table_name='CSKS')
        )

        assert result['table'] == 'CSKS'
        assert result['action'] == 'remove'
        mgr.remove_table.assert_called_once_with('CSKS')

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_remove_with_wrong_confirmation_raises_without_calling_manager(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mock_mgr_cls.return_value = mgr

        with pytest.raises(ValueError, match="Confirmation invalide"):
            apply_table_action.function(
                **_ctx(table='CSKS', action='remove', confirm_table_name='WRONG')
            )
        mgr.remove_table.assert_not_called()

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_remove_with_empty_confirmation_raises(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        with pytest.raises(ValueError, match="Confirmation invalide"):
            apply_table_action.function(**_ctx(table='CSKS', action='remove', confirm_table_name=''))

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_remove_table_not_found_raises_runtime_error(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.remove_table.return_value = False
        mock_mgr_cls.return_value = mgr

        with pytest.raises(RuntimeError, match="introuvable"):
            apply_table_action.function(
                **_ctx(table='CSKS', action='remove', confirm_table_name='CSKS')
            )


class TestApplyTableActionEnableDisable:
    """Tests pour enable/disable."""

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_enable(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.set_enabled.return_value = True
        mock_mgr_cls.return_value = mgr

        result = apply_table_action.function(**_ctx(table='CSKS', action='enable'))

        mgr.set_enabled.assert_called_once_with('CSKS', True)
        assert result['detail'] == 'activée'

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_disable(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.set_enabled.return_value = True
        mock_mgr_cls.return_value = mgr

        result = apply_table_action.function(**_ctx(table='CSKS', action='disable'))

        mgr.set_enabled.assert_called_once_with('CSKS', False)
        assert result['detail'] == 'désactivée'

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_disable_not_found_raises(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.set_enabled.return_value = False
        mock_mgr_cls.return_value = mgr

        with pytest.raises(RuntimeError, match="introuvable"):
            apply_table_action.function(**_ctx(table='CSKS', action='disable'))

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_enable_not_found_raises(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.set_enabled.return_value = False
        mock_mgr_cls.return_value = mgr

        with pytest.raises(RuntimeError, match="introuvable"):
            apply_table_action.function(**_ctx(table='CSKS', action='enable'))


class TestApplyTableActionPurge:
    """Tests pour purge_on/purge_off (variable amue_tables_to_purge)."""

    @patch('amue.tasks.table_manage_dag.apply_table_action.VarMgr')
    def test_purge_on_adds_table_to_empty_list(self, mock_varmgr):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mock_varmgr.get.return_value = '[]'

        result = apply_table_action.function(**_ctx(table='CSKS', action='purge_on'))

        mock_varmgr.set.assert_called_once_with('amue_tables_to_purge', ['CSKS'])
        assert '1 table' in result['detail']

    @patch('amue.tasks.table_manage_dag.apply_table_action.VarMgr')
    def test_purge_on_is_idempotent(self, mock_varmgr):
        """La table est déjà dans la liste : pas de doublon."""
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mock_varmgr.get.return_value = '["CSKS", "BKPF"]'

        apply_table_action.function(**_ctx(table='csks', action='purge_on'))

        mock_varmgr.set.assert_called_once_with('amue_tables_to_purge', ['BKPF', 'CSKS'])

    @patch('amue.tasks.table_manage_dag.apply_table_action.VarMgr')
    def test_purge_off_removes_table(self, mock_varmgr):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mock_varmgr.get.return_value = '["CSKS", "BKPF"]'

        apply_table_action.function(**_ctx(table='CSKS', action='purge_off'))

        mock_varmgr.set.assert_called_once_with('amue_tables_to_purge', ['BKPF'])

    @patch('amue.tasks.table_manage_dag.apply_table_action.VarMgr')
    def test_purge_off_table_not_in_list_is_noop_safe(self, mock_varmgr):
        """Retirer une table absente de la liste ne lève pas d'erreur."""
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mock_varmgr.get.return_value = '["BKPF"]'

        result = apply_table_action.function(**_ctx(table='CSKS', action='purge_off'))

        mock_varmgr.set.assert_called_once_with('amue_tables_to_purge', ['BKPF'])
        assert result['action'] == 'purge_off'

    @patch('amue.tasks.table_manage_dag.apply_table_action.VarMgr')
    def test_purge_on_recovers_from_corrupt_variable(self, mock_varmgr):
        """Variable illisible (pas du JSON) : repart d'une liste vide plutôt que de planter."""
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mock_varmgr.get.return_value = 'not json at all'

        apply_table_action.function(**_ctx(table='CSKS', action='purge_on'))

        mock_varmgr.set.assert_called_once_with('amue_tables_to_purge', ['CSKS'])


class TestApplyTableActionConfigure:
    """Tests pour action=configure (PK / delta / requête ECC)."""

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_configure_updates_only_provided_fields(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.save_advanced_config.return_value = True
        mock_mgr_cls.return_value = mgr

        apply_table_action.function(
            **_ctx(table='CSKS', action='configure', advanced_primary_key='BUKRS,KOSTL')
        )

        mgr.save_advanced_config.assert_called_once_with(
            'CSKS', primary_key='BUKRS,KOSTL', delta=None, ecc_query=None
        )

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_configure_blank_fields_become_none_not_empty_string(self, mock_mgr_cls):
        """Un champ laissé vide dans le formulaire ne doit pas écraser la valeur existante."""
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.save_advanced_config.return_value = True
        mock_mgr_cls.return_value = mgr

        apply_table_action.function(**_ctx(
            table='CSKS', action='configure',
            advanced_primary_key='', advanced_delta_column='  ', advanced_ecc_query='',
        ))

        mgr.save_advanced_config.assert_called_once_with(
            'CSKS', primary_key=None, delta=None, ecc_query=None
        )

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_configure_not_found_raises(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        mgr = MagicMock()
        mgr.save_advanced_config.return_value = False
        mock_mgr_cls.return_value = mgr

        with pytest.raises(RuntimeError, match="introuvable"):
            apply_table_action.function(**_ctx(table='CSKS', action='configure'))


class TestApplyTableActionValidation:
    """Tests pour les garde-fous généraux."""

    def test_no_table_raises(self):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        with pytest.raises(ValueError, match="Aucune table"):
            apply_table_action.function(**_ctx(table='', action='disable'))

    @patch('amue.tasks.table_manage_dag.apply_table_action.TableConfigManager')
    def test_unknown_action_raises(self, mock_mgr_cls):
        from amue.tasks.table_manage_dag.apply_table_action import apply_table_action

        with pytest.raises(ValueError, match="Action inconnue"):
            apply_table_action.function(**_ctx(table='CSKS', action='explode'))
