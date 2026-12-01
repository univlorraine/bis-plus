# tests/common/infrastructure/observability/test_structured_logging.py
"""Tests unitaires pour la détection de disponibilité de structlog."""
import sys
from unittest.mock import patch

from common.infrastructure.observability.structured_logging import is_enabled


class TestIsEnabled:
    """Tests pour is_enabled()."""

    def test_true_when_structlog_importable(self):
        """structlog est une dépendance du projet : disponible dans cet environnement."""
        assert is_enabled() is True

    def test_false_when_structlog_not_importable(self):
        """Simule l'absence de structlog (ImportError) : retourne False sans lever."""
        with patch.dict(sys.modules, {'structlog': None}):
            assert is_enabled() is False
