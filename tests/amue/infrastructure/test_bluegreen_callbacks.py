# tests/amue/infrastructure/test_bluegreen_callbacks.py
"""Tests unitaires pour dag_failure_rollback (callback niveau DAG — rollback blue/green uniquement)."""
from unittest.mock import MagicMock, patch


def make_context(with_exception=True, with_ti=True):
    """Construit un contexte Airflow minimal."""
    ctx = {}
    if with_exception:
        ctx['exception'] = Exception("Task failed")
    if with_ti:
        ti = MagicMock()
        ti.dag_id = 'test_dag'
        ti.xcom_pull.return_value = None
        ctx['task_instance'] = ti
    ctx['dag_run'] = MagicMock()
    ctx['execution_date'] = '2026-03-17T02:00:00'
    return ctx


class TestDagFailureRollback:
    """Tests pour dag_failure_rollback (callback niveau DAG — rollback blue/green uniquement)."""

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_releases_bluegreen_lock_when_in_progress(self, MockBGM):
        """Le verrou blue/green est libéré si un import est en cours."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = True
        MockBGM.return_value.get_target_schema.return_value = 'splus_green'

        dag_failure_rollback(make_context())

        MockBGM.return_value.release_import_lock.assert_called_once_with(mark_completed=False)

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_renames_target_schema_to_offline_on_failure(self, MockBGM):
        """Le schéma cible est renommé en _offline après libération du verrou."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = True
        MockBGM.return_value.get_target_schema.return_value = 'splus_green'

        dag_failure_rollback(make_context())

        MockBGM.return_value.rename_schema_to_offline.assert_called_once_with('splus_green')

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_rename_called_even_when_not_in_progress(self, MockBGM):
        """rename_schema_to_offline est toujours appelé (idempotent), même sans verrou actif."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = False
        MockBGM.return_value.get_target_schema.return_value = 'splus_green'

        dag_failure_rollback(make_context())

        MockBGM.return_value.rename_schema_to_offline.assert_called_once_with('splus_green')
        MockBGM.return_value.release_import_lock.assert_not_called()

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_no_lock_release_when_not_in_progress(self, MockBGM):
        """Pas de libération de verrou si aucun import en cours."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = False

        dag_failure_rollback(make_context())

        MockBGM.return_value.release_import_lock.assert_not_called()

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_does_not_raise_on_lock_release_failure(self, MockBGM):
        """Exception lors de la libération du verrou est swallowée."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.side_effect = Exception("BDD down")

        # Ne doit pas lever
        dag_failure_rollback(make_context())

    @patch('amue.infrastructure.notifications.notifier.NotificationService')
    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_does_not_send_email(self, MockBGM, MockNS):
        """dag_failure_rollback n'envoie pas d'email (c'est le rôle de send_failure_notification)."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = False

        dag_failure_rollback(make_context())

        MockNS.assert_not_called()

    @patch('airflow.models.dagrun.DagRunTriggeredByType')
    @patch('airflow.api.common.trigger_dag.trigger_dag')
    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_triggers_sync_schemas_dag(self, MockBGM, mock_trigger_dag, MockTriggeredBy):
        """amue_sync_schemas est déclenché après le rollback, avec un run_id dérivé de l'heure courante."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = False

        dag_failure_rollback(make_context())

        mock_trigger_dag.assert_called_once()
        call_kwargs = mock_trigger_dag.call_args.kwargs
        assert call_kwargs['dag_id'] == 'amue_sync_schemas'
        assert call_kwargs['run_id'].startswith('failure_cleanup_')

    @patch('airflow.api.common.trigger_dag.trigger_dag')
    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_does_not_raise_when_trigger_dag_fails(self, MockBGM, mock_trigger_dag):
        """Une exception au déclenchement de amue_sync_schemas est swallowée (loggée en warning)."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = False
        mock_trigger_dag.side_effect = Exception("DAG déjà en cours")

        # Ne doit pas lever
        dag_failure_rollback(make_context())

    @patch('airflow.api.common.trigger_dag.trigger_dag')
    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_still_triggers_sync_when_schema_rename_fails(self, MockBGM, mock_trigger_dag):
        """Le déclenchement de amue_sync_schemas est tenté même si le rollback blue/green a échoué."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.side_effect = Exception("BDD down")

        dag_failure_rollback(make_context())

        mock_trigger_dag.assert_called_once()

    @patch('common.application.bluegreen.bluegreen_manager.BlueGreenManager')
    def test_logs_when_schema_already_offline(self, MockBGM):
        """rename_schema_to_offline() retournant False (schéma introuvable/déjà offline) ne lève pas."""
        from amue.infrastructure.bluegreen_callbacks import dag_failure_rollback

        MockBGM.return_value.is_import_in_progress.return_value = False
        MockBGM.return_value.rename_schema_to_offline.return_value = False

        # Ne doit pas lever
        dag_failure_rollback(make_context())
