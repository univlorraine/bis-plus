# tests/common/infrastructure/notifications/test_failure_callback_helpers.py
"""Tests unitaires pour enrich_context_with_failed_tasks et notify_error_safe."""
from unittest.mock import MagicMock

from common.infrastructure.notifications.failure_callback_helpers import (
    enrich_context_with_failed_tasks,
    notify_error_safe,
)


_NO_DAG_RUN = object()


def make_context(with_exception=False, dag_run=_NO_DAG_RUN):
    """Construit un contexte Airflow minimal."""
    ctx = {}
    if with_exception:
        ctx['exception'] = Exception("Task failed")
    ctx['dag_run'] = MagicMock() if dag_run is _NO_DAG_RUN else dag_run
    return ctx


class TestEnrichContextWithFailedTasks:
    """Tests pour enrich_context_with_failed_tasks."""

    def test_returns_empty_report_when_task_level_exception_present(self):
        """Contexte task-level (exception déjà posée) : rien à enrichir, rapport vide."""
        ctx = make_context(with_exception=True)

        report = enrich_context_with_failed_tasks(ctx)

        assert report == {}

    def test_returns_empty_report_when_no_dag_run(self):
        """Pas de dag_run dans le contexte : rapport vide."""
        ctx = make_context(dag_run=None)

        report = enrich_context_with_failed_tasks(ctx)

        assert report == {}

    def test_falls_back_to_generic_message_when_get_task_instances_raises(self):
        """dag_run.get_task_instances() indisponible (AttributeError Task SDK) : message générique."""
        dag_run = MagicMock()
        dag_run.get_task_instances.side_effect = AttributeError("not available")
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx)

        assert report['error_type'] == 'DAGFailure'
        assert 'DAG' in report['error_message']
        assert 'failed_tasks' not in report

    def test_falls_back_to_generic_message_when_no_failed_tasks(self):
        """Aucune task en échec retournée : message générique."""
        dag_run = MagicMock()
        dag_run.get_task_instances.return_value = []
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx)

        assert report['error_message'] == "Le DAG a échoué — consulter les logs des tâches pour le détail"
        assert 'failed_tasks' not in report

    def test_generic_message_includes_dag_label_when_provided(self):
        """dag_label est inclus dans le préfixe du message générique."""
        dag_run = MagicMock()
        dag_run.get_task_instances.return_value = []
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx, dag_label='ECC')

        assert report['error_message'] == "Le DAG ECC a échoué — consulter les logs des tâches pour le détail"

    def test_builds_failed_tasks_list_from_dag_run(self):
        """Les task instances en échec sont listées avec task_id/map_index/duration."""
        failed_ti = MagicMock()
        failed_ti.task_id = 'import_data'
        failed_ti.map_index = -1
        failed_ti.duration = 12.54
        dag_run = MagicMock()
        dag_run.get_task_instances.return_value = [failed_ti]
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx)

        assert report['failed_tasks'] == [{'task_id': 'import_data', 'map_index': -1, 'duration': 12.5}]
        assert report['error_message'] == "Tâches en échec : import_data"
        assert report['error_type'] == 'DAGFailure'

    def test_includes_map_index_in_name_for_mapped_task(self):
        """Une task mappée (map_index >= 0) a son index dans le nom affiché."""
        failed_ti = MagicMock()
        failed_ti.task_id = 'import_data'
        failed_ti.map_index = 3
        failed_ti.duration = 5.0
        dag_run = MagicMock()
        dag_run.get_task_instances.return_value = [failed_ti]
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx)

        assert report['error_message'] == "Tâches en échec : import_data[3]"

    def test_duration_none_when_task_has_no_duration(self):
        """duration absente ou None sur la task instance : reportée comme None (pas d'exception)."""
        failed_ti = MagicMock()
        failed_ti.task_id = 'import_data'
        failed_ti.map_index = -1
        failed_ti.duration = None
        dag_run = MagicMock()
        dag_run.get_task_instances.return_value = [failed_ti]
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx)

        assert report['failed_tasks'][0]['duration'] is None

    def test_multiple_failed_tasks_joined_in_message(self):
        """Plusieurs tâches en échec sont toutes listées dans error_message, séparées par une virgule."""
        ti1 = MagicMock(task_id='import_data', map_index=0, duration=1.0)
        ti2 = MagicMock(task_id='sync_to_active', map_index=-1, duration=2.0)
        dag_run = MagicMock()
        dag_run.get_task_instances.return_value = [ti1, ti2]
        ctx = make_context(dag_run=dag_run)

        report = enrich_context_with_failed_tasks(ctx)

        assert report['error_message'] == "Tâches en échec : import_data[0], sync_to_active"
        assert len(report['failed_tasks']) == 2


class TestNotifyErrorSafe:
    """Tests pour notify_error_safe."""

    def test_returns_true_and_calls_notify_error_on_success(self):
        """Le service est construit, notify_error(report) appelé, True si succès."""
        report = {'error_message': 'boom'}
        service = MagicMock()
        service.notify_error.return_value = True

        result = notify_error_safe(report, lambda: service)

        assert result is True
        service.notify_error.assert_called_once_with(report)

    def test_returns_false_when_notify_error_returns_false(self):
        """notify_error() retourne False (échec d'envoi) : notify_error_safe le répercute."""
        service = MagicMock()
        service.notify_error.return_value = False

        result = notify_error_safe({}, lambda: service)

        assert result is False

    def test_returns_false_when_service_factory_raises(self):
        """Une exception lors de la construction du service est swallowée."""
        def factory():
            raise RuntimeError("config manquante")

        result = notify_error_safe({}, factory)

        assert result is False

    def test_returns_false_when_notify_error_raises(self):
        """Une exception levée par notify_error() est swallowée (un callback ne doit jamais lever)."""
        service = MagicMock()
        service.notify_error.side_effect = Exception("SMTP down")

        result = notify_error_safe({}, lambda: service)

        assert result is False

    def test_does_not_raise(self):
        """Ne lève jamais, quelle que soit l'erreur sous-jacente."""
        def factory():
            raise Exception("boom")

        notify_error_safe({}, factory, dag_label='ECC')
