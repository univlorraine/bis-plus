# amue/notifications/templates_import.py
"""Layer: infrastructure

Template d'email pour les rapports d'import (AMUE, ECC)."""
from typing import Any, Dict

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class ImportTemplates(BaseTemplates):
    """Template HTML pour les notifications de succès d'import."""

    @classmethod
    def render_success(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour un rapport d'import réussi.

        Contexte attendu :
            title           : titre de l'email
            subtitle        : sous-titre (date d'exécution)
            dag_id          : ID du DAG
            execution_date  : date d'exécution ISO
            duration        : durée formatée (ex. '12m 30s')
            tables_imported : liste de dicts par table
            total_rows      : lignes insérées (total)
            total_fetched   : lignes récupérées depuis l'API
            total_updated   : lignes mises à jour
            extra_message   : message complémentaire (optionnel)
        """
        tables_imported = context.get('tables_imported', [])
        total_rows = context.get('total_rows', 0)
        total_fetched = context.get('total_fetched', total_rows)

        rows = []
        for table in tables_imported:
            status = table.get('status', 'success')
            rows.append({
                'name': table.get('table_name', 'unknown'),
                'rows_fetched': f"{table.get('rows_fetched', 0):,}",
                'rows_inserted': f"{table.get('rows_inserted', table.get('rows', 0)):,}",
                'rows_updated': f"{table.get('rows_updated', 0):,}",
                'import_type': table.get('import_type', 'full'),
                'status': status,
                'badge_class': 'badge-success' if status == 'success' else 'badge-error',
            })

        return render_template(
            'import_success.html.j2',
            title=context.get('title', 'Import Réussi'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('success'),
            dag_id=context.get('dag_id', 'unknown'),
            execution_date=context.get('execution_date', ''),
            duration=context.get('duration', 'N/A'),
            tables_count=len(tables_imported),
            total_fetched=f"{total_fetched:,}",
            total_rows=f"{total_rows:,}",
            total_updated=f"{context.get('total_updated', 0):,}",
            extra_message=context.get('extra_message', ''),
            rows=rows,
        )
