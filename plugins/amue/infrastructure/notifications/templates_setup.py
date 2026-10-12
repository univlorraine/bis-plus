# amue/notifications/templates_setup.py
"""Layer: infrastructure

Template d'email pour les alertes de setup des tables."""
from typing import Any, Dict

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


def _fp_badge(flag) -> str:
    """Badge HTML pour un indicateur de changement de fingerprint (True/False/None)."""
    if flag is True:
        return '<span class="badge badge-error">modifié</span>'
    if flag is False:
        return '<span class="badge badge-success">inchangé</span>'
    return '<span style="color:#999">N/A</span>'


class SetupTemplates(BaseTemplates):
    """Template HTML pour les notifications d'anomalie de setup."""

    @classmethod
    def render_setup_error(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour une alerte de setup incomplet.

        Contexte attendu :
            title          : titre de l'email
            subtitle       : date
            dag_id         : ID du DAG
            tables_blocked : liste de dicts pour les tables bloquées
                             {table_name, fp_api_changed, fp_local_changed,
                              columns_count, ul_diff}
            tables_error   : liste de dicts pour les tables en erreur
                             {table_name, error}
        """
        tables_blocked = context.get('tables_blocked', [])
        tables_error = context.get('tables_error', [])

        summary_parts = []
        if tables_blocked:
            summary_parts.append(
                f"<strong>{len(tables_blocked)}</strong> table(s) bloquée(s) "
                "(changement de structure détecté)"
            )
        if tables_error:
            summary_parts.append(f"<strong>{len(tables_error)}</strong> table(s) en erreur")
        summary_html = ' — '.join(summary_parts)

        blocked_rows = []
        for t in tables_blocked:
            fp_api = t.get('fp_api_changed')
            fp_local = t.get('fp_local_changed')

            if fp_api is True and fp_local is True:
                cause = "Colonnes ajoutées / supprimées (API + config locale)"
            elif fp_api is True:
                cause = "Types ou colonnes côté API uniquement"
            elif fp_local is True:
                cause = "Clés primaires UL ou types PG modifiés (config locale)"
            else:
                cause = t.get('error', 'Structure modifiée')

            blocked_rows.append({
                'name': t.get('table_name', 'unknown'),
                'cols': t.get('columns_count'),
                'fp_api_badge': _fp_badge(fp_api),
                'fp_ul_badge': _fp_badge(fp_local),
                'cause': cause,
                'diff_text': t.get('ul_diff', ''),
            })

        error_rows = [
            {'name': t.get('table_name', 'unknown'), 'error': t.get('error', '')}
            for t in tables_error
        ]

        return render_template(
            'setup_error.html.j2',
            title=context.get('title', 'Anomalie Setup Tables'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning'),
            dag_id=context.get('dag_id', 'unknown'),
            summary_html=summary_html,
            blocked_rows=blocked_rows,
            error_rows=error_rows,
            show_actions=True,
            actions=(
                "- Vérifiez les changements de structure dans l'API AMUE<br>"
                "- Mettez à jour la configuration locale si nécessaire<br>"
                "- Relancez <code>amue_table_setup</code> après correction"
            ),
        )
