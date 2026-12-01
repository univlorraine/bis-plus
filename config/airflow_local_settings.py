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
