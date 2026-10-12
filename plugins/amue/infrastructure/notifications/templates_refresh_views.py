# amue/notifications/templates_refresh_views.py
"""Layer: infrastructure

Template d'email pour les rapports de rafraîchissement des vues custom."""
import re
from typing import Any, Dict, List

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class RefreshViewsTemplates(BaseTemplates):
    """Template HTML pour les notifications de rafraîchissement des vues custom."""

    @classmethod
    def render_refresh_views_success(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour une notification de rafraîchissement réussi.

        Contexte attendu :
            title           : titre de l'email
            subtitle        : date d'exécution
            dag_id          : ID du DAG ('amue_refresh_views')
            target_schema   : schéma cible (ex. 'splus_blue')
            ok              : nombre de vues créées avec succès
            ko              : nombre de vues en échec
            files_processed : liste des fichiers traités avec succès
        """
        ok = context.get('ok', 0)
        ko = context.get('ko', 0)
        files_processed: List[str] = context.get('files_processed', [])
        files_failed: List[Dict[str, str]] = context.get('files_failed', [])
        is_partial = ko > 0

        processed_rows = [{'view': cls._view_name(f), 'filename': f} for f in files_processed]
        failed_rows = [
            {
                'view': cls._view_name(f['filename']),
                'filename': f['filename'],
                'error': f.get('error', 'Erreur inconnue'),
            }
            for f in files_failed
        ]

        status_badge = (
            '<span class="badge badge-warning">partiel</span>'
            if is_partial else
            '<span class="badge badge-success">succès</span>'
        )

        return render_template(
            'refresh_views_success.html.j2',
            title=context.get('title', 'Rafraîchissement Vues Réussi'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning') if is_partial else cls.header_color('sync'),
            dag_id=context.get('dag_id', 'unknown'),
            target_schema=context.get('target_schema', '?'),
            ok=ok,
            ko=ko,
            total=ok + ko,
            counter_ko_color='#c62828' if ko > 0 else '#999',
            border_color='#FF9800' if is_partial else '#2196F3',
            status_badge=status_badge,
            processed_rows=processed_rows,
            failed_rows=failed_rows,
            show_actions=ko > 0,
            actions=(
                "- Consultez les logs de <code>refresh_custom_views</code> pour identifier les vues en erreur<br>"
                "- Vérifiez la syntaxe SQL des fichiers concernés dans <code>scripts/sql/custom_views/</code><br>"
                "- Relancez <code>amue_refresh_views</code> une fois les fichiers corrigés"
            ) if ko > 0 else '',
        )

    @classmethod
    def render_switch_custom_views_ko(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour une alerte de vues custom en échec lors du switch.

        Contexte attendu :
            title         : titre de l'email
            subtitle      : date d'exécution
            dag_id        : ID du DAG ('amue_multi_table_import')
            target_schema : schéma cible (ex. 'splus_blue')
            ko            : nombre de vues en échec
            files_failed  : liste de dicts {"filename": ..., "error": ...}
        """
        files_failed: List[Dict[str, str]] = context.get('files_failed', [])
        failed_rows = [
            {
                'view': cls._view_name(f['filename']),
                'filename': f['filename'],
                'error': f.get('error', 'Erreur inconnue'),
            }
            for f in files_failed
        ]

        return render_template(
            'switch_views_ko.html.j2',
            title=context.get('title', 'Vues custom en échec'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning'),
            dag_id=context.get('dag_id', 'unknown'),
            target_schema=context.get('target_schema', '?'),
            ko=context.get('ko', 0),
            failed_rows=failed_rows,
            show_actions=True,
            actions=(
                "- Consultez les logs de <code>switch_views</code> pour le détail des erreurs<br>"
                "- Corrigez les fichiers SQL dans <code>scripts/sql/custom_views/</code><br>"
                "- Relancez <code>amue_refresh_views</code> pour rebâtir les vues custom"
            ),
        )

    @staticmethod
    def _view_name(filename: str) -> str:
        """
        Dérive le nom de la vue depuis le nom de fichier SQL.

        Exemples :
            '10_v_mon_rapport.sql' → 'v_mon_rapport'
            'v_check_auth.sql'     → 'v_check_auth'
            'my_view.sql'          → 'my_view'
        """
        name = re.sub(r'\.sql$', '', filename, flags=re.IGNORECASE)
        name = re.sub(r'^\d+_', '', name)
        return name
