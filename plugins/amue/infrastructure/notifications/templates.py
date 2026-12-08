"""
Layer: infrastructure

Templates HTML unifiés pour les notifications AMUE.

Ce module assemble tous les templates par type de DAG en une seule classe
NotificationTemplates pour la compatibilité avec les services existants.

Structure des templates :
    common.infrastructure.notifications.base_templates  — styles CSS et helpers HTML partagés
    templates_error.py                    — render_error         (tous les DAGs)
    templates_import.py                   — render_success        (import AMUE / ECC)
    templates_sync.py                     — render_sync_success   (amue_sync_schemas)
    templates_rollback.py                 — render_rollback_success (amue_rollback)
    templates_setup.py                    — render_setup_error    (amue_table_setup)
    templates_discovery.py                — render_discovery_success (amue_table_discovery)
    templates_status.py                   — render_status_report    (amue_status_report)
    templates_table_manage.py             — render_table_manage_success (amue_table_manage)
    templates_validate_views.py           — render_custom_views_validation (amue_validate_views)
"""
from common.infrastructure.notifications.base_templates import BaseTemplates
from amue.infrastructure.notifications.templates_error import ErrorTemplates
from amue.infrastructure.notifications.templates_import import ImportTemplates
from amue.infrastructure.notifications.templates_discovery import DiscoveryTemplates
from amue.infrastructure.notifications.templates_refresh_views import RefreshViewsTemplates
from amue.infrastructure.notifications.templates_rollback import RollbackTemplates
from amue.infrastructure.notifications.templates_setup import SetupTemplates
from amue.infrastructure.notifications.templates_status import StatusReportTemplates
from amue.infrastructure.notifications.templates_sync import SyncTemplates
from amue.infrastructure.notifications.templates_table_manage import TableManageTemplates
from amue.infrastructure.notifications.templates_validate_views import ValidateViewsTemplates


class NotificationTemplates(
    ErrorTemplates,
    ImportTemplates,
    SyncTemplates,
    RollbackTemplates,
    SetupTemplates,
    RefreshViewsTemplates,
    DiscoveryTemplates,
    StatusReportTemplates,
    TableManageTemplates,
    ValidateViewsTemplates,
    BaseTemplates,
):
    """
    Classe assemblant tous les templates de notification.

    Méthodes disponibles :
        render_error(context)                  — erreur générique
        render_success(context)                — import AMUE / ECC réussi
        render_sync_success(context)           — synchronisation blue/green réussie
        render_rollback_success(context)       — rollback blue/green réussi
        render_setup_error(context)            — anomalie de setup (tables bloquées)
        render_refresh_views_success(context)  — rafraîchissement vues custom réussi
        render_discovery_success(context)      — découverte de tables AMUE
        render_status_report(context)          — état système à la demande
        render_table_manage_success(context)   — action de gestion de table
        render_custom_views_validation(context) — validation des vues custom (dry-run)
    """
