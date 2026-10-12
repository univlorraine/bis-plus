"""Layer: infrastructure

Templates HTML pour les notifications ECC."""
from typing import Any, Dict

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class ECCNotificationTemplates(BaseTemplates):
    """
    Templates HTML pour les notifications ECC.

    Hérite directement de `BaseTemplates` (common) — ECC est totalement
    découplé d'AMUE. Implémente `render_success` (rapport d'import) et
    `render_error` (notification d'erreur générique).
    """

    @classmethod
    def render_success(cls, context: Dict[str, Any]) -> str:
        """Rapport de succes ECC avec badge orange et colonne Ignorees."""
        dag_id = context.get('dag_id', 'ecc_multi_table_import')
        execution_date = context.get('execution_date', '')
        duration = context.get('duration', 'N/A')
        tables_imported = context.get('tables_imported', [])
        total_rows = context.get('total_rows', 0)
        total_fetched = context.get('total_fetched', total_rows)
        total_updated = context.get('total_updated', 0)
        total_skipped = context.get('total_skipped', 0)

        info_items = [
            ('DAG :', f'<strong>{dag_id}</strong>'),
            ('Date :', execution_date),
            ('Durée :', f'<strong>{duration}</strong>'),
            ('Tables :', f'<strong>{len(tables_imported)}</strong> table(s)'),
            ('Lignes source :', f'<strong>{total_fetched:,}</strong> ligne(s) récupérée(s)'),
            ('Lignes DB :', f'<strong>{total_rows:,}</strong> ligne(s) insérée(s)'),
            ('Mises à jour :', f'<strong>{total_updated:,}</strong> ligne(s) mise(s) à jour'),
            ('Ignorées :', f'<strong>{total_skipped:,}</strong> ligne(s) protégée(s) sifac_plus'),
            ('Statut :', (
                '<span class="badge" style="background: #fff3e0; color: #ef6c00;">ECC</span>'
                '<span class="badge badge-success" style="margin-left: 6px;">succès</span>'
            )),
        ]

        rows = []
        for table in tables_imported:
            status = table.get('status', 'success')
            rows.append({
                'name': table.get('table_name', table.get('name', 'unknown')),
                'rows_fetched': f"{table.get('rows_fetched', 0):,}",
                'rows_inserted': f"{table.get('rows_inserted', table.get('rows', 0)):,}",
                'rows_updated': f"{table.get('rows_updated', 0):,}",
                'rows_skipped': f"{table.get('rows_skipped', 0):,}",
                'import_type': table.get('import_type', 'full'),
                'status': status,
                'badge_class': 'badge-success' if status == 'success' else 'badge-error',
            })

        return render_template(
            'ecc_success.html.j2',
            title=context.get('title', 'Import ECC Réussi'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('success'),
            info_items=info_items,
            rows=rows,
        )

    @classmethod
    def render_error(cls, context: Dict[str, Any]) -> str:
        """Notification d'erreur ECC (template générique)."""
        dag_id = context.get('dag_id', 'ecc_multi_table_import')
        task_id = context.get('task_id', 'unknown')
        error_type = context.get('error_type', 'UnknownError')

        info_items = [
            ('DAG :', f'<strong>{dag_id}</strong>'),
            ('Tâche :', f'<strong>{task_id}</strong>'),
            ("Type d'erreur :", f'<code>{error_type}</code>'),
            ('Statut :', (
                '<span class="badge" style="background: #fff3e0; color: #ef6c00;">ECC</span>'
                '<span class="badge badge-error" style="margin-left: 6px;">failed</span>'
            )),
        ]

        return render_template(
            'ecc_error.html.j2',
            title=context.get('title', 'Erreur Import ECC'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            info_items=info_items,
            error_message=context.get('error_message', 'Erreur inconnue'),
            show_actions=True,
        )
