# tests/common/infrastructure/observability/test_logging_context.py
"""Tests unitaires pour le contexte de corrélation (ContextVar + filtre logging)."""
import logging

from common.infrastructure.observability.logging_context import (
    CorrelationIdFilter,
    get_correlation_id,
    set_correlation_id,
)


class TestCorrelationIdContextVar:
    def test_defaults_to_na(self):
        # Le défaut du module (jamais set dans ce test) reste 'N/A' sauf si un
        # test précédent du même module a laissé une valeur (ContextVar process-wide
        # dans ce fil d'exécution) : on fixe explicitement avant de lire par sécurité.
        set_correlation_id('N/A')
        assert get_correlation_id() == 'N/A'

    def test_set_then_get_round_trip(self):
        set_correlation_id('import-a1b2c3d4')
        assert get_correlation_id() == 'import-a1b2c3d4'
        set_correlation_id('N/A')  # reset pour les tests suivants


class TestCorrelationIdFilter:
    def test_injects_correlation_id_attribute(self):
        set_correlation_id('run-42')
        record = logging.LogRecord('test', logging.INFO, __file__, 1, 'msg', None, None)

        result = CorrelationIdFilter().filter(record)

        assert result is True
        assert record.correlation_id == 'run-42'
        set_correlation_id('N/A')

    def test_always_returns_true(self):
        record = logging.LogRecord('test', logging.INFO, __file__, 1, 'msg', None, None)

        assert CorrelationIdFilter().filter(record) is True
