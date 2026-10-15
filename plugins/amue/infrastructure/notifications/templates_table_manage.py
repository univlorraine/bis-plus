# amue/notifications/templates_table_manage.py
"""Layer: infrastructure

Template d'email pour les rapports de gestion de table (amue_table_manage)."""
from typing import Any, Dict

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template

_ACTION_LABELS = {
    'remove': 'Retrait du suivi',
    'enable': 'Activation',
    'disable': 'Désactivation',
    'purge_on': 'Ajout à la purge avant import',
    'purge_off': 'Retrait de la purge avant import',
    'configure': 'Mise à jour de la config avancée',
}


class TableManageTemplates(BaseTemplates):
    """Template HTML pour les notifications de gestion de table."""

    @classmethod
    def render_table_manage_success(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour un rapport d'action de gestion de table.

        Contexte attendu :
            title    : titre de l'email
            subtitle : date d'exécution
            dag_id   : ID du DAG ('amue_table_manage')
            table    : nom de la table concernée
            action   : remove | enable | disable | purge_on | purge_off | configure
            detail   : description de ce qui a été fait
        """
        action = context.get('action', '?')
        action_label = _ACTION_LABELS.get(action, action)

        return render_template(
            'table_manage_success.html.j2',
            title=context.get('title', 'Gestion de table AMUE'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning') if action == 'remove' else cls.header_color('sync'),
            dag_id=context.get('dag_id', 'unknown'),
            table=context.get('table', '?'),
            action=action,
            action_label=action_label,
            detail=context.get('detail', ''),
        )
