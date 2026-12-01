# tests/amue/tasks/refresh_views_dag/test_refresh_custom_views.py
"""Tests unitaires pour la task refresh_custom_views."""
from unittest.mock import patch


class TestRefreshCustomViews:
    """Tests pour la task de recréation des vues custom."""

    @patch('amue.tasks.refresh_views_dag.refresh_custom_views.ViewSwitcher')
    def test_refreshes_views_for_active_schema(self, MockSwitcher):
        """Délègue à ViewSwitcher.refresh_custom_views() avec le schéma actif."""
        from amue.tasks.refresh_views_dag.refresh_custom_views import refresh_custom_views

        MockSwitcher.return_value.refresh_custom_views.return_value = {
            'ok': 3, 'ko': 0, 'target_schema': 'splus_green', 'files_processed': ['v1.sql'],
        }

        result = refresh_custom_views.function({'active_schema': 'splus_green'})

        MockSwitcher.return_value.refresh_custom_views.assert_called_once_with('splus_green')
        assert result['ok'] == 3
        assert result['ko'] == 0

    @patch('amue.tasks.refresh_views_dag.refresh_custom_views.ViewSwitcher')
    def test_returns_switcher_result_verbatim(self, MockSwitcher):
        """Le dict retourné par ViewSwitcher est transmis tel quel (y compris en cas d'échecs)."""
        from amue.tasks.refresh_views_dag.refresh_custom_views import refresh_custom_views

        expected = {'ok': 1, 'ko': 2, 'target_schema': 'splus_blue', 'files_processed': ['v1.sql']}
        MockSwitcher.return_value.refresh_custom_views.return_value = expected

        result = refresh_custom_views.function({'active_schema': 'splus_blue'})

        assert result == expected
