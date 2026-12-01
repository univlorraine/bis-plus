"""
Point d'extension officiel Airflow (auto-importé depuis $AIRFLOW_HOME/config,
cf. airflow.settings.import_local_settings).

Filtre le warning cosmétique émis en double par le PluginsManager d'Airflow
3.4.0 pour le plugin interne du provider apache-kafka (enregistré via entry
point, pas un fichier de ce dépôt — cf. `airflow plugins`) :

    Plugin 'kafka_event_producer' already registered, skipping
    Failed to load 1 plugin file(s): ['kafka_event_producer']

Sans effet fonctionnel (le plugin se charge correctement malgré le warning,
DAGs/tests inchangés) — purement pour alléger les logs de démarrage de
chaque process (apiserver, scheduler, dag-processor, triggerer).
"""
import logging

_SUPPRESSED_SUBSTRINGS = (
    "Plugin 'kafka_event_producer' already registered",
    "Failed to load 1 plugin file(s): ['kafka_event_producer']",
)


class _SuppressKafkaPluginDoubleLoadWarning(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        return not any(s in message for s in _SUPPRESSED_SUBSTRINGS)


logging.getLogger("airflow.plugins_manager").addFilter(_SuppressKafkaPluginDoubleLoadWarning())


# ─────────────────────────────────────────────────────────────────────────────
# Correlation ID — branchement explicite de plugins/common/infrastructure/
# observability/logging_context.py (CorrelationIdFilter), jamais chargé
# jusqu'ici (cf. CHANGELOG.md, section Removed de config/log_config.py).
#
# Airflow 3.x rend ses logs via structlog (ProcessorFormatter), pas via le
# `%`-style logging stdlib classique : un logging.Filter qui se contente de
# positionner `record.correlation_id` (ce que fait CorrelationIdFilter) n'a
# aucun effet visible, le pipeline de rendu ne lit pas les attributs arbitraires
# du LogRecord (vérifié empiriquement : record.correlation_id posé mais jamais
# affiché). Le seul mécanisme que structlog restitue automatiquement est son
# propre contextvars (processor `merge_contextvars`, déjà dans le
# foreign_pre_chain par défaut d'Airflow).
#
# On garde donc CorrelationIdFilter tel que documenté (elle reste utile pour
# d'éventuels handlers avec un Formatter stdlib classique, ex. fichiers de
# logs de tâches), et on la complète par un pont vers les contextvars de
# structlog.
#
# Ce fichier est importé avant que configure_logging() ne crée les handlers
# (vérifié empiriquement : logging.getLogger().handlers est vide à ce stade,
# donc impossible d'attacher le pont aux instances de handler ici). Comme
# StreamHandler n'override pas Handler.handle(), un patch de
# logging.Handler.handle au niveau classe s'applique à tout handler créé
# ensuite, quel que soit le moment de sa création.
# ─────────────────────────────────────────────────────────────────────────────
import structlog

from common.infrastructure.observability.logging_context import (
    CorrelationIdFilter,
    get_correlation_id,
)

logging.getLogger().addFilter(CorrelationIdFilter())

_original_handler_handle = logging.Handler.handle


def _handle_with_correlation_id_bridge(self: logging.Handler, record: logging.LogRecord) -> bool:
    structlog.contextvars.bind_contextvars(correlation_id=get_correlation_id())
    return _original_handler_handle(self, record)


logging.Handler.handle = _handle_with_correlation_id_bridge
