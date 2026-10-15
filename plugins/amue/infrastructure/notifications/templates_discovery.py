# amue/notifications/templates_discovery.py
"""Layer: infrastructure

Template d'email pour les rapports de découverte de tables AMUE."""
from typing import Any, Dict, List

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template


class DiscoveryTemplates(BaseTemplates):
    """Template HTML pour les notifications de découverte de tables (amue_table_discovery)."""

    @classmethod
    def render_discovery_success(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour un rapport de découverte de tables.

        Contexte attendu :
            title           : titre de l'email
            subtitle        : date d'exécution
            dag_id          : ID du DAG ('amue_table_discovery')
            available       : nombre de tables exposées par l'API
            new             : nombre de tables nouvelles (absentes avant ce run)
            added           : liste des noms de tables enregistrées dans ce run
            unknown         : liste des noms demandés mais non trouvés (typo, déjà
                              enregistrés, ou absents du statut API)
            setup_triggered : amue_table_setup a-t-il été déclenché
        """
        added: List[str] = context.get('added', [])
        unknown: List[str] = context.get('unknown', [])
        has_unknown = bool(unknown)

        return render_template(
            'discovery_success.html.j2',
            title=context.get('title', 'Découverte de tables AMUE'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning') if has_unknown else cls.header_color('sync'),
            dag_id=context.get('dag_id', 'unknown'),
            available=context.get('available', 0),
            new=context.get('new', 0),
            added=added,
            unknown=unknown,
            has_unknown=has_unknown,
            setup_triggered=context.get('setup_triggered', False),
        )
