# amue/notifications/templates_validate_views.py
"""Layer: infrastructure

Template d'email pour le rapport de validation des vues custom (dry-run)."""
from typing import Any, Dict, List

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template
from amue.infrastructure.notifications.templates_refresh_views import RefreshViewsTemplates


class ValidateViewsTemplates(BaseTemplates):
    """Template HTML pour le rapport de validation des vues custom (amue_validate_views)."""

    @classmethod
    def render_custom_views_validation(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML du rapport de validation des vues custom (dry-run).

        Contexte attendu :
            title         : titre de l'email
            subtitle      : date d'exécution
            dag_id        : ID du DAG ('amue_validate_views')
            target_schema : schéma contre lequel la validation a été faite
            ok            : nombre de vues compilées sans erreur
            ko            : nombre de vues en échec
            files_processed : liste des fichiers validés avec succès
            files_failed     : liste de dicts {"filename": ..., "error": ...}
        """
        ok = context.get('ok', 0)
        ko = context.get('ko', 0)
        files_processed: List[str] = context.get('files_processed', [])
        files_failed: List[Dict[str, str]] = context.get('files_failed', [])
        is_partial = ko > 0

        processed_rows = [
            {'view': RefreshViewsTemplates._view_name(f), 'filename': f} for f in files_processed
        ]
        failed_rows = [
            {
                'view': RefreshViewsTemplates._view_name(f['filename']),
                'filename': f['filename'],
                'error': f.get('error', 'Erreur inconnue'),
            }
            for f in files_failed
        ]

        status_badge = (
            '<span class="badge badge-warning">erreurs détectées</span>'
            if is_partial else
            '<span class="badge badge-success">succès</span>'
        )

        return render_template(
            'custom_views_validation.html.j2',
            title=context.get('title', 'Validation des vues custom'),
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
                "- Consultez le détail des erreurs ci-dessus pour chaque vue<br>"
                "- Corrigez les fichiers SQL dans <code>scripts/sql/custom_views/</code><br>"
                "- Relancez <code>./manage.sh validate-custom-views</code> (ou ce DAG) pour vérifier"
            ) if ko > 0 else '',
        )
