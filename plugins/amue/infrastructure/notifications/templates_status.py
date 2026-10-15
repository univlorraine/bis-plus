# amue/notifications/templates_status.py
"""Layer: infrastructure

Template d'email pour le rapport d'état système à la demande (amue_status_report)."""
from typing import Any, Dict, Optional

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class StatusReportTemplates(BaseTemplates):
    """Template HTML pour le rapport d'état système blue/green (à la demande)."""

    @classmethod
    def render_status_report(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour un rapport d'état système à la demande.

        Contexte attendu :
            title               : titre de l'email
            subtitle            : date d'exécution
            dag_id              : ID du DAG ('amue_status_report')
            active_schema       : schéma actif (ex. 'splus_green')
            inactive_schema     : schéma inactif (ex. 'splus_blue')
            lock_info           : dict ou None — {import_in_progress, import_started_at,
                                  import_correlation_id, is_stale, target_schema}
            last_successful_run : dernier import global réussi (ISO 8601) ou None
            last_report_start   : dernier point de départ delta (ISO 8601) ou None
        """
        lock_info: Optional[Dict[str, Any]] = context.get('lock_info')
        import_in_progress = bool(lock_info)
        is_stale = bool(lock_info and lock_info.get('is_stale'))

        return render_template(
            'status_report.html.j2',
            title=context.get('title', 'État système AMUE'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning') if is_stale else cls.header_color('sync'),
            dag_id=context.get('dag_id', 'unknown'),
            active_schema=context.get('active_schema', '?'),
            inactive_schema=context.get('inactive_schema', '?'),
            import_in_progress=import_in_progress,
            is_stale=is_stale,
            lock_info=lock_info or {},
            last_successful_run=context.get('last_successful_run') or 'jamais enregistré',
            last_report_start=context.get('last_report_start') or 'jamais enregistré',
        )
