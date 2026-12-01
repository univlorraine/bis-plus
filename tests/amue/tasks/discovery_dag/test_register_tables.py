# tests/amue/tasks/discovery_dag/test_register_tables.py
"""Tests unitaires pour la task register_tables."""
from unittest.mock import patch


class TestRegisterTables:
    """Tests pour la task d'enregistrement des tables sélectionnées dans splus_admin.amue_tables."""

    @patch('amue.tasks.discovery_dag.register_tables.TableConfigManager')
    def test_add_all_discovered_registers_every_new_table(self, MockTCM):
        """add_all_discovered=True enregistre toutes les tables 'new', sans filtrage."""
        from amue.tasks.discovery_dag.register_tables import register_tables

        MockTCM.return_value.register_tables.return_value = ['LFA1', 'T001']
        discovery = {'new': ['LFA1', 'T001'], 'available': [], 'known': []}

        result = register_tables.function(discovery, params={'add_all_discovered': True})

        MockTCM.return_value.register_tables.assert_called_once_with(['LFA1', 'T001'], enabled=True)
        assert result == {'added': ['LFA1', 'T001'], 'unknown': []}

    @patch('amue.tasks.discovery_dag.register_tables.TableConfigManager')
    def test_explicit_selection_filters_by_tables_to_add(self, MockTCM):
        """Sans add_all_discovered, seules les tables de tables_to_add sont visées."""
        from amue.tasks.discovery_dag.register_tables import register_tables

        MockTCM.return_value.register_tables.return_value = ['LFA1']
        discovery = {'new': ['LFA1', 'T001'], 'available': [], 'known': []}

        result = register_tables.function(
            discovery, params={'tables_to_add': [' lfa1 ']}
        )

        MockTCM.return_value.register_tables.assert_called_once_with(['LFA1'], enabled=True)
        assert result == {'added': ['LFA1'], 'unknown': []}

    @patch('amue.tasks.discovery_dag.register_tables.TableConfigManager')
    def test_unknown_requested_tables_are_reported(self, MockTCM):
        """Un nom demandé absent de discovery['new'] est remonté dans 'unknown', pas juste loggé."""
        from amue.tasks.discovery_dag.register_tables import register_tables

        discovery = {'new': ['LFA1'], 'available': [], 'known': []}

        result = register_tables.function(discovery, params={'tables_to_add': ['TYPO1']})

        assert result['unknown'] == ['TYPO1']
        MockTCM.return_value.register_tables.assert_not_called()

    @patch('amue.tasks.discovery_dag.register_tables.TableConfigManager')
    def test_no_target_returns_early_without_calling_manager(self, MockTCM):
        """Liste de cibles vide : ne pas appeler TableConfigManager.register_tables()."""
        from amue.tasks.discovery_dag.register_tables import register_tables

        discovery = {'new': [], 'available': [], 'known': []}

        result = register_tables.function(discovery, params={'add_all_discovered': True})

        MockTCM.return_value.register_tables.assert_not_called()
        assert result == {'added': [], 'unknown': []}

    @patch('amue.tasks.discovery_dag.register_tables.TableConfigManager')
    def test_enabled_default_is_forwarded(self, MockTCM):
        """enabled_default du Param est transmis à register_tables()."""
        from amue.tasks.discovery_dag.register_tables import register_tables

        MockTCM.return_value.register_tables.return_value = ['LFA1']
        discovery = {'new': ['LFA1'], 'available': [], 'known': []}

        register_tables.function(
            discovery, params={'add_all_discovered': True, 'enabled_default': False}
        )

        MockTCM.return_value.register_tables.assert_called_once_with(['LFA1'], enabled=False)
