# amue/notifications/templates_error.py
"""
Layer: infrastructure

Templates d'email pour les notifications d'erreur.

render_error() est le point d'entrée unique. Il dispatche vers un sous-template
adapté au type d'erreur, avec fallback générique si aucun ne correspond.

Sous-templates disponibles (fichiers .html.j2 dans templates/) :
    DAGFailure                                          → error_dag_failure.html.j2
    AMUENetworkError / ConnectionError / TimeoutError … → error_network.html.j2
    AMUEAuthError                                       → error_auth.html.j2
    ConcurrentImportError                               → error_concurrent.html.j2
    StructureChangeDetected / AMUEStructureChangedError → error_structure.html.j2
    TableNotFoundError / AMUETableNotFoundError         → error_table_not_found.html.j2
    SyncError                                           → error_sync.html.j2
    ViewSwitchError / AMUEBlueGreenError                → error_view_switch.html.j2
    AMUEDatabaseError / AMUEBatchError / AMUEImportError → error_database.html.j2
    Fallback                                            → error_default.html.j2 (extrait tronqué)
"""
from typing import Any, Dict, List

from common.infrastructure.notifications.base_templates import BaseTemplates
from common.infrastructure.notifications.jinja_env import render_template

# --- Groupes d'error_type pour le dispatch ---

_NETWORK_ERRORS = frozenset({
    'AMUENetworkError',
    'AMUEAPIError',
    'ConnectionError',
    'ConnectionResetError',
    'TimeoutError',
    'OSError',
})

_AUTH_ERRORS = frozenset({
    'AMUEAuthError',
})

_CONCURRENT_ERRORS = frozenset({
    'ConcurrentImportError',
})

_STRUCTURE_ERRORS = frozenset({
    'StructureChangeDetected',
    'AMUEStructureChangedError',
    'AMUESchemaError',
})

_TABLE_NOT_FOUND_ERRORS = frozenset({
    'TableNotFoundError',
    'AMUETableNotFoundError',
})

_SYNC_ERRORS = frozenset({
    'SyncError',
})

_VIEW_SWITCH_ERRORS = frozenset({
    'ViewSwitchError',
    'AMUEBlueGreenError',
})

_DATABASE_ERRORS = frozenset({
    'AMUEDatabaseError',
    'AMUEBatchError',
    'AMUEImportError',
})

_ERROR_TITLES = {
    'DAGFailure':                'Échec DAG — Import AMUE',
    'AMUENetworkError':          'Erreur Réseau — Import AMUE',
    'AMUEAPIError':              'Erreur API — Import AMUE',
    'ConnectionError':           'Erreur Réseau — Import AMUE',
    'ConnectionResetError':      'Erreur Réseau — Import AMUE',
    'TimeoutError':              'Timeout Réseau — Import AMUE',
    'OSError':                   'Erreur Réseau — Import AMUE',
    'AMUEAuthError':             'Erreur Authentification — Import AMUE',
    'ConcurrentImportError':     'Import Concurrent Détecté',
    'StructureChangeDetected':   'Structure Modifiée — Import AMUE',
    'AMUEStructureChangedError': 'Structure Modifiée — Import AMUE',
    'AMUESchemaError':           'Erreur Schéma — Import AMUE',
    'TableNotFoundError':        'Table Introuvable — Import AMUE',
    'AMUETableNotFoundError':    'Table Introuvable — Import AMUE',
    'SyncError':                 'Erreur Sync Blue/Green — AMUE',
    'ViewSwitchError':           'CRITIQUE — Switch Vues AMUE',
    'AMUEBlueGreenError':        'CRITIQUE — Blue/Green AMUE',
    'AMUEDatabaseError':         'Erreur Base de Données — Import AMUE',
    'AMUEBatchError':            'Erreur Batch Insert — Import AMUE',
    'AMUEImportError':           'Erreur Import — Import AMUE',
}


def _shape_failed_tasks(tasks: List[Dict[str, Any]]) -> List[Dict[str, str]]:
    """Pré-calcule le libellé et la durée affichée pour le tableau des tâches en échec."""
    rows = []
    for t in tasks:
        task_id = t.get('task_id', 'unknown')
        map_index = t.get('map_index', -1)
        label = f"{task_id}[{map_index}]" if map_index >= 0 else task_id
        duration = t.get('duration')
        rows.append({
            'label': label,
            'duration_display': f"{duration}s" if duration is not None else 'N/A',
        })
    return rows


class ErrorTemplates(BaseTemplates):
    """Templates HTML pour les notifications d'erreur, avec dispatch par type."""

    # ------------------------------------------------------------------
    # Point d'entrée public
    # ------------------------------------------------------------------

    @classmethod
    def render_error(cls, context: Dict[str, Any]) -> str:
        """
        Génère le HTML pour une notification d'erreur.

        Dispatche vers un sous-template spécialisé selon error_type,
        ou vers le template générique (extrait) si aucun ne correspond.

        Contexte attendu :
            title         : titre de l'email
            subtitle      : date
            dag_id        : ID du DAG
            task_id       : ID de la tâche
            error_type    : type d'erreur (nom de classe ou chaîne nommée)
            error_message : message d'erreur complet
            status        : statut (failed)
            failed_tasks  : liste de dicts {task_id, map_index, duration}
        """
        error_type = context.get('error_type', 'UnknownError')
        context['title'] = _ERROR_TITLES.get(error_type, f'Erreur {error_type} — Import AMUE')

        if error_type == 'DAGFailure':
            return cls._render_error_dag_failure(context)
        if error_type in _NETWORK_ERRORS:
            return cls._render_error_network(context)
        if error_type in _AUTH_ERRORS:
            return cls._render_error_auth(context)
        if error_type in _CONCURRENT_ERRORS:
            return cls._render_error_concurrent(context)
        if error_type in _STRUCTURE_ERRORS:
            return cls._render_error_structure(context)
        if error_type in _TABLE_NOT_FOUND_ERRORS:
            return cls._render_error_table_not_found(context)
        if error_type in _SYNC_ERRORS:
            return cls._render_error_sync(context)
        if error_type in _VIEW_SWITCH_ERRORS:
            return cls._render_error_view_switch(context)
        if error_type in _DATABASE_ERRORS:
            return cls._render_error_database(context)
        return cls._render_error_default(context)

    # ------------------------------------------------------------------
    # Sous-templates spécialisés
    # ------------------------------------------------------------------

    @classmethod
    def _render_error_dag_failure(cls, context: Dict[str, Any]) -> str:
        """
        Template pour un échec au niveau DAG (on_failure_callback DAG-level).

        Affiche la liste des tâches en échec de manière prominente.
        Pas de section "message d'erreur" car l'exception n'est pas remontée.
        """
        return render_template(
            'error_dag_failure.html.j2',
            title=context.get('title', 'Échec du DAG'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            show_actions=True,
            dag_id=context.get('dag_id', 'unknown'),
            error_message=context.get('error_message', ''),
            failed_tasks=_shape_failed_tasks(context.get('failed_tasks', [])),
        )

    @classmethod
    def _render_error_network(cls, context: Dict[str, Any]) -> str:
        """Template pour les erreurs réseau (timeout, connexion refusée, API indisponible)."""
        return render_template(
            'error_network.html.j2',
            title=context.get('title', 'Erreur Réseau'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            error_type=context.get('error_type', 'NetworkError'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Vérifiez que le VPN est actif et que la source de données est joignable<br>"
                "- Vérifiez la connexion PostgreSQL (host, port, credentials)<br>"
                "- Consultez les logs Airflow pour l'URL et le code d'erreur précis<br>"
                "- Relancez le DAG une fois la connectivité rétablie"
            ),
        )

    @classmethod
    def _render_error_auth(cls, context: Dict[str, Any]) -> str:
        """Template pour les erreurs d'authentification OAuth."""
        return render_template(
            'error_auth.html.j2',
            title=context.get('title', "Erreur d'Authentification"),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Vérifiez les variables Airflow : <code>amue_client_id</code>,"
                " <code>amue_client_secret</code>, <code>amue_token_url</code><br>"
                "- Vérifiez que le compte de service n'est pas bloqué<br>"
                "- Contactez l'équipe AMUE si les credentials sont corrects"
            ),
        )

    @classmethod
    def _render_error_concurrent(cls, context: Dict[str, Any]) -> str:
        """Template pour un import concurrent détecté (verrou blue/green actif)."""
        return render_template(
            'error_concurrent.html.j2',
            title=context.get('title', 'Import Concurrent Détecté'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning'),
            dag_id=context.get('dag_id', 'unknown'),
            show_actions=True,
            actions=(
                "- Vérifiez dans Airflow que l'import en cours se termine correctement<br>"
                "- Si le verrou est bloqué, déclenchez <code>amue_rollback</code><br>"
                "- Relancez ce DAG une fois l'import précédent terminé"
            ),
        )

    @classmethod
    def _render_error_default(cls, context: Dict[str, Any]) -> str:
        """Template générique (fallback). Affiche un extrait de l'erreur."""
        return render_template(
            'error_default.html.j2',
            title=context.get('title', 'Erreur Détectée'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            error_type=context.get('error_type', 'UnknownError'),
            status=context.get('status', 'failed'),
            excerpt=cls._excerpt(context.get('error_message', 'Erreur inconnue')),
            failed_tasks=_shape_failed_tasks(context.get('failed_tasks', [])),
            show_actions=True,
        )

    @classmethod
    def _render_error_structure(cls, context: Dict[str, Any]) -> str:
        """
        Template pour un changement de structure de table détecté.

        Se produit quand le fingerprint d'une table a changé (colonnes ajoutées,
        supprimées, ou types modifiés côté API ou config locale).
        La table est bloquée jusqu'à validation manuelle.
        """
        return render_template(
            'error_structure.html.j2',
            title=context.get('title', 'Structure de Table Modifiée'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('warning'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            error_type=context.get('error_type', 'StructureChangeDetected'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Vérifiez les colonnes ajoutées/supprimées côté API AMUE<br>"
                "- Mettez à jour la configuration locale si le changement est attendu<br>"
                "- Relancez <code>amue_table_setup</code> pour recalculer les fingerprints<br>"
                "- Si la structure est correcte, le prochain import se débloquera automatiquement"
            ),
        )

    @classmethod
    def _render_error_table_not_found(cls, context: Dict[str, Any]) -> str:
        """
        Template pour une table configurée mais absente du statut API.

        Indique une incohérence entre la configuration Airflow (amue_tables_to_import)
        et les tables effectivement exposées par l'API AMUE.
        """
        return render_template(
            'error_table_not_found.html.j2',
            title=context.get('title', "Table Introuvable dans l'API"),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Vérifiez que les tables sont bien exposées par l'API AMUE<br>"
                "- Vérifiez la variable Airflow <code>amue_tables_to_import</code>"
                " (ou la table <code>splus_admin.amue_tables</code>)<br>"
                "- Vérifiez que le statut de polling est complet (endpoint <code>/status</code>)<br>"
                "- Retirez les tables manquantes de la configuration si elles n'existent plus"
            ),
        )

    @classmethod
    def _render_error_sync(cls, context: Dict[str, Any]) -> str:
        """
        Template pour un échec de synchronisation blue/green.

        Se produit quand la copie de tables entre schémas blue et green échoue
        sur une ou plusieurs tables.
        """
        return render_template(
            'error_sync.html.j2',
            title=context.get('title', 'Erreur de Synchronisation Blue/Green'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Consultez les logs de <code>run_sync</code> pour identifier les tables en erreur<br>"
                "- Vérifiez la connexion PostgreSQL et les droits sur les schémas blue/green<br>"
                "- Relancez <code>amue_sync_schemas</code> manuellement une fois le problème résolu"
            ),
        )

    @classmethod
    def _render_error_view_switch(cls, context: Dict[str, Any]) -> str:
        """
        Template pour un échec du switch atomique des vues blue/green.

        C'est une erreur critique : les vues splus peuvent pointer vers un schéma
        incomplet ou être dans un état inconsistant. Le rollback est recommandé.
        """
        return render_template(
            'error_view_switch.html.j2',
            title=context.get('title', 'Erreur Critique — Switch des Vues'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Vérifiez immédiatement les vues <code>splus.*</code> en base PostgreSQL<br>"
                "- Si les vues sont incohérentes, déclenchez <code>amue_rollback</code><br>"
                "- Consultez les logs de <code>switch_views</code> pour le détail de l'erreur<br>"
                "- N'importez pas de nouvelles données avant résolution"
            ),
        )

    @classmethod
    def _render_error_database(cls, context: Dict[str, Any]) -> str:
        """
        Template pour les erreurs de base de données (connexion, batch insert, import).

        AMUEDatabaseError, AMUEBatchError, AMUEImportError indiquent une panne
        PostgreSQL ou un échec d'écriture — pas un bug applicatif.
        """
        return render_template(
            'error_database.html.j2',
            title=context.get('title', 'Erreur Base de Données'),
            subtitle=context.get('subtitle', ''),
            header_color=cls.header_color('error'),
            dag_id=context.get('dag_id', 'unknown'),
            task_id=context.get('task_id', 'unknown'),
            error_type=context.get('error_type', 'DatabaseError'),
            excerpt=cls._excerpt(context.get('error_message', '')),
            show_actions=True,
            actions=(
                "- Vérifiez la connexion PostgreSQL (host, port, credentials, pool)<br>"
                "- Consultez les logs Airflow pour l'erreur SQL précise<br>"
                "- Vérifiez que le schéma cible et les tables existent<br>"
                "- Relancez le DAG une fois la base de données disponible"
            ),
        )

    # ------------------------------------------------------------------
    # Composants partagés
    # ------------------------------------------------------------------

    @staticmethod
    def _excerpt(message: str) -> str:
        """Retourne le message complet, ou 'Erreur inconnue' si vide."""
        return message if message else 'Erreur inconnue'
