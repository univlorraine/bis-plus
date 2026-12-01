# tests/amue/tasks/refresh_views_dag/test_detect_active_schema.py
"""Tests unitaires pour la task detect_active_schema."""
import pytest
from unittest.mock import patch


class TestDetectActiveSchema:
    """Tests pour la task de détection du schéma actif blue/green."""

    @patch('amue.tasks.refresh_views_dag.detect_active_schema.ViewSwitcher')
    def test_returns_active_schema(self, MockSwitcher):
        """Retourne le schéma actif détecté par ViewSwitcher."""
        from amue.tasks.refresh_views_dag.detect_active_schema import detect_active_schema

        MockSwitcher.return_value.get_current_target_schema.return_value = 'splus_green'

        result = detect_active_schema.function()

        assert result == {'active_schema': 'splus_green'}

    @patch('amue.tasks.refresh_views_dag.detect_active_schema.ViewSwitcher')
    def test_raises_when_no_active_view_found(self, MockSwitcher):
        """Lève RuntimeError si aucune vue n'existe encore dans splus."""
        from amue.tasks.refresh_views_dag.detect_active_schema import detect_active_schema

        MockSwitcher.return_value.get_current_target_schema.return_value = None

        with pytest.raises(RuntimeError, match="Impossible de déterminer le schéma actif"):
            detect_active_schema.function()
