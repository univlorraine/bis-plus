"""Tests de fumée pour ErrorTemplates (dispatch par error_type + rendu Jinja).

Aucun test dédié n'existait avant la migration Jinja (templates_error.py,
831 lignes, 10 sous-templates) — ce fichier couvre le dispatch de
render_error() vers chacun des 10 sous-templates, plus l'échappement HTML.
"""
from unittest.mock import patch

import pytest


def _render(**context):
    from amue.infrastructure.notifications.templates_error import ErrorTemplates
    with patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager') as m:
        m.get.side_effect = lambda key, default=None: default
        return ErrorTemplates.render_error(context)


class TestRenderErrorDispatch:
    """Chaque error_type doit dispatcher vers son sous-template et son titre."""

    def test_dag_failure(self):
        html = _render(
            error_type='DAGFailure', dag_id='amue_x',
            failed_tasks=[{'task_id': 't1', 'map_index': 2, 'duration': 12.3}],
        )
        assert 'Échec DAG' in html
        assert 't1[2]' in html
        assert '12.3s' in html

    def test_dag_failure_without_failed_tasks(self):
        """Pas de tableau des tâches si failed_tasks est vide (cas DAG-level sans détail)."""
        html = _render(error_type='DAGFailure', dag_id='amue_x', error_message='échec générique')
        assert 'Échec DAG' in html
        assert 'échec générique' in html

    @pytest.mark.parametrize('error_type', [
        'AMUENetworkError', 'ConnectionError', 'ConnectionResetError', 'TimeoutError', 'OSError',
    ])
    def test_network_errors(self, error_type):
        html = _render(error_type=error_type, dag_id='amue_x', task_id='t1', error_message='net down')
        assert 'Erreur de Connexion Réseau' in html
        assert 'net down' in html

    def test_auth_error(self):
        html = _render(error_type='AMUEAuthError', dag_id='amue_x', task_id='t1', error_message='401')
        assert "Erreur d'Authentification OAuth" in html
        assert '401' in html

    def test_concurrent_error(self):
        html = _render(error_type='ConcurrentImportError', dag_id='amue_x')
        assert 'Import Concurrent Détecté' in html

    @pytest.mark.parametrize('error_type', [
        'StructureChangeDetected', 'AMUEStructureChangedError', 'AMUESchemaError',
    ])
    def test_structure_errors(self, error_type):
        html = _render(error_type=error_type, dag_id='amue_x', task_id='t1', error_message='diff')
        assert 'Structure de Table Modifiée' in html
        assert 'bloqué' in html

    @pytest.mark.parametrize('error_type', ['TableNotFoundError', 'AMUETableNotFoundError'])
    def test_table_not_found_errors(self, error_type):
        html = _render(error_type=error_type, dag_id='amue_x', task_id='t1', error_message='CSKS')
        assert 'Introuvable' in html
        assert 'CSKS' in html

    def test_sync_error(self):
        html = _render(error_type='SyncError', dag_id='amue_x', error_message='copy failed')
        assert 'Synchronisation Blue/Green Échouée' in html
        assert 'copy failed' in html

    @pytest.mark.parametrize('error_type', ['ViewSwitchError', 'AMUEBlueGreenError'])
    def test_view_switch_errors(self, error_type):
        html = _render(error_type=error_type, dag_id='amue_x', task_id='t1', error_message='switch failed')
        assert 'CRITIQUE' in html
        assert 'switch failed' in html

    @pytest.mark.parametrize('error_type', ['AMUEDatabaseError', 'AMUEBatchError', 'AMUEImportError'])
    def test_database_errors(self, error_type):
        html = _render(error_type=error_type, dag_id='amue_x', task_id='t1', error_message='db down')
        assert 'Erreur Base de Données PostgreSQL' in html
        assert 'db down' in html

    def test_unknown_error_type_falls_back_to_default(self):
        html = _render(error_type='SomeWeirdError', dag_id='amue_x', task_id='t1', error_message='weird')
        assert 'Erreur SomeWeirdError' in html
        assert 'weird' in html

    def test_default_without_error_message_shows_fallback_text(self):
        html = _render(error_type='UnknownError', dag_id='amue_x', task_id='t1')
        assert 'Erreur inconnue' in html


class TestRenderErrorEscaping:
    """Le message d'erreur doit être échappé (pas d'injection HTML dans le mail)."""

    def test_error_message_is_escaped(self):
        html = _render(
            error_type='AMUEDatabaseError', dag_id='amue_x', task_id='t1',
            error_message='<script>alert(1)</script>',
        )
        assert '<script>' not in html
        assert '&lt;script&gt;' in html

    def test_error_message_newlines_become_br(self):
        html = _render(
            error_type='AMUEDatabaseError', dag_id='amue_x', task_id='t1',
            error_message='line1\nline2',
        )
        assert 'line1<br>' in html
        assert 'line2' in html
