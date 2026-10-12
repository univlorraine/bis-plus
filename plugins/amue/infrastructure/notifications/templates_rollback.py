# amue/notifications/templates_rollback.py
"""Layer: infrastructure

Template d'email pour les rapports de rollback blue/green."""
from typing import Any, Dict

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class RollbackTemplates(BaseTemplates):
    """Template HTML pour les notifications de rollback blue/green."""

    @classmethod
    def render_rollback_success(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour une notification de rollback réussi.

        Contexte attendu :
            title           : titre de l'email
            subtitle        : date d'exécution
            dag_id          : ID du DAG ('amue_rollback')
            previous_schema : schéma qui était actif avant (ex. 'splus_green')
            new_schema      : schéma maintenant actif (ex. 'splus_blue')
        """
        return render_template(
            'rollback_success.html.j2',
            title=context.get('title', 'Rollback Réussi'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('rollback'),
            dag_id=context.get('dag_id', 'unknown'),
            previous_schema=context.get('previous_schema', '?'),
            new_schema=context.get('new_schema', '?'),
        )
