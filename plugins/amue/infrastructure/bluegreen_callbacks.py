# amue/infrastructure/bluegreen_callbacks.py
"""
Layer: infrastructure

Callback Airflow de rollback blue/green après échec de DAG.

Déplacé hors de notifications/callbacks.py (2026-10) : ce callback ne
concerne pas l'envoi d'email, il pilote l'orchestration blue/green via
BlueGreenManager après un échec au niveau DAG.
"""
import logging
from typing import Any, Dict

logger = logging.getLogger(__name__)


def dag_failure_rollback(context: Dict[str, Any]) -> None:
    """
    Callback Airflow niveau DAG pour le rollback blue/green après échec.

    Cette fonction est appelée au niveau du DAG (on_failure_callback sur @dag).
    Elle gère UNIQUEMENT le rollback de l'état blue/green et le déclenchement
    de amue_sync_schemas. Elle n'envoie PAS d'email (les emails sont envoyés
    au niveau des tâches via send_failure_notification dans default_args).

    Args:
        context: Contexte Airflow du DAG en échec
    """
    logger.info("Rollback blue/green après échec du DAG")

    # Rollback blue/green : libère le verrou si actif, puis remet le schéma cible en _offline.
    # Le rename est tenté indépendamment du verrou (idempotent : no-op si le schéma n'existe pas).
    # Cela couvre aussi le cas où init_bluegreen a renommé le schéma mais échoué avant mark_import_started.
    try:
        from common.application.bluegreen.bluegreen_manager import BlueGreenManager

        manager = BlueGreenManager()
        target_schema = manager.get_target_schema()

        if manager.is_import_in_progress():
            manager.release_import_lock(mark_completed=False)
            logger.info("Verrou blue/green libéré après échec du DAG")

        renamed = manager.rename_schema_to_offline(target_schema)
        if renamed:
            logger.info(f"[ROLLBACK] Schéma {target_schema!r} → {target_schema}_offline")
        else:
            logger.info(f"[ROLLBACK] Schéma {target_schema!r} introuvable ou déjà offline — aucune action")
    except Exception as e:
        logger.error(f"Erreur lors du rollback blue/green: {e}")

    # Déclenche amue_sync_schemas pour nettoyer le schéma inactif
    try:
        from airflow.api.common.trigger_dag import trigger_dag
        from airflow.models.dagrun import DagRunTriggeredByType
        from datetime import datetime
        run_id = f"failure_cleanup_{datetime.utcnow().strftime('%Y%m%dT%H%M%S')}"
        trigger_dag(dag_id='amue_sync_schemas', run_id=run_id, triggered_by=DagRunTriggeredByType.OPERATOR)
        logger.info(f"[ROLLBACK] amue_sync_schemas déclenché (run_id={run_id})")
    except Exception as e:
        logger.warning(f"[ROLLBACK] Impossible de déclencher amue_sync_schemas: {e}")

    logger.info("Rollback blue/green terminé")
