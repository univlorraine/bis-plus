# amue/notifications/templates_sync.py
"""Layer: infrastructure

Template d'email pour les rapports de synchronisation blue/green."""
from typing import Any, Dict

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class SyncTemplates(BaseTemplates):
    """Template HTML pour les notifications de synchronisation blue/green."""

    @classmethod
    def render_sync_success(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour un rapport de synchronisation réussie.

        Contexte attendu :
            title          : titre de l'email
            subtitle       : date d'exécution
            dag_id         : ID du DAG
            source         : schéma source (ex. 'splus_blue')
            target         : schéma cible (ex. 'splus_green')
            tables_synced  : nombre de tables synchronisées avec succès
            tables_failed  : nombre de tables en échec (0 si succès total)
            tables_detail  : liste de dicts {table_name, rows_inserted, status}
        """
        tables_detail = context.get('tables_detail', [])
        tables_failed = context.get('tables_failed', 0)
        total_rows = sum(t.get('rows_inserted', 0) for t in tables_detail)

        status_badge = (
            '<span class="badge badge-warning">partiel</span>'
            if tables_failed > 0
            else '<span class="badge badge-success">succès</span>'
        )

        rows = []
        for table in tables_detail:
            status = table.get('status', 'success')
            rows.append({
                'name': table.get('table_name', 'unknown'),
                'rows_display': f"{table.get('rows_inserted', table.get('rows_fetched', 0)):,}",
                'status': status,
                'badge_class': 'badge-success' if status == 'success' else 'badge-error',
            })

        return render_template(
            'sync_success.html.j2',
            title=context.get('title', 'Synchronisation Réussie'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('sync'),
            dag_id=context.get('dag_id', 'unknown'),
            source=context.get('source', '?'),
            target=context.get('target', '?'),
            tables_synced=context.get('tables_synced', 0),
            tables_failed=tables_failed,
            total_rows=f"{total_rows:,}",
            status_badge=status_badge,
            rows=rows,
        )
