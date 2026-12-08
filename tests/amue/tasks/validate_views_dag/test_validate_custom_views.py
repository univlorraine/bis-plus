# tests/amue/tasks/validate_views_dag/test_validate_custom_views.py
"""Tests unitaires pour la task validate_custom_views."""
from unittest.mock import patch


class TestValidateCustomViews:
    """Tests pour la task de validation (dry-run) des vues custom."""

    @patch('amue.tasks.validate_views_dag.validate_custom_views.ViewSwitcher')
    def test_validates_views_for_active_schema(self, MockSwitcher):
        """Délègue à ViewSwitcher.validate_custom_views() avec le schéma actif."""
        from amue.tasks.validate_views_dag.validate_custom_views import validate_custom_views

        MockSwitcher.return_value.validate_custom_views.return_value = {
            'ok': 3, 'ko': 0, 'target_schema': 'splus_green',
            'files_processed': ['v1.sql'], 'files_failed': [],
        }

        result = validate_custom_views.function({'active_schema': 'splus_green'})

        MockSwitcher.return_value.validate_custom_views.assert_called_once_with('splus_green')
        assert result['ok'] == 3
        assert result['ko'] == 0

    @patch('amue.tasks.validate_views_dag.validate_custom_views.ViewSwitcher')
    def test_returns_switcher_result_verbatim(self, MockSwitcher):
        """Le dict retourné par ViewSwitcher est transmis tel quel (y compris en cas d'échecs)."""
        from amue.tasks.validate_views_dag.validate_custom_views import validate_custom_views

        expected = {
            'ok': 1, 'ko': 2, 'target_schema': 'splus_blue',
            'files_processed': ['v1.sql'],
            'files_failed': [
                {'filename': 'v2.sql', 'error': 'colonne inconnue: foo'},
                {'filename': 'v3.sql', 'error': 'syntax error at or near "FORM"'},
            ],
        }
        MockSwitcher.return_value.validate_custom_views.return_value = expected

        result = validate_custom_views.function({'active_schema': 'splus_blue'})

        assert result == expected

    @patch('amue.tasks.validate_views_dag.validate_custom_views.ViewSwitcher')
    def test_logs_each_failed_view_with_its_error(self, MockSwitcher, caplog):
        """Chaque vue en échec est loguée individuellement avec le détail de son erreur
        (exigence : un listing complet des vues en erreur et leur raison, pas juste un total)."""
        import logging
        from amue.tasks.validate_views_dag.validate_custom_views import validate_custom_views

        MockSwitcher.return_value.validate_custom_views.return_value = {
            'ok': 0, 'ko': 2, 'target_schema': 'splus_blue',
            'files_processed': [],
            'files_failed': [
                {'filename': 'v2.sql', 'error': 'colonne inconnue: foo'},
                {'filename': 'v3.sql', 'error': 'syntax error at or near "FORM"'},
            ],
        }

        with caplog.at_level(logging.ERROR):
            validate_custom_views.function({'active_schema': 'splus_blue'})

        assert any('v2.sql' in r.message and 'colonne inconnue: foo' in r.message for r in caplog.records)
        assert any('v3.sql' in r.message and 'syntax error at or near "FORM"' in r.message for r in caplog.records)
