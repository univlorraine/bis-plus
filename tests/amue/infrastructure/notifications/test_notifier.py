"""Tests pour NotificationService (notifier.py) — AMUE."""
from unittest.mock import MagicMock, patch


class TestNotificationService:
    """Tests pour NotificationService (notify_error / notify_success génériques)."""

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_init(self, mock_email_varmgr, mock_notifier_varmgr):
        """Initialisation du service"""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: {
            'amue_report_recipients': 'admin@example.com, user@example.com',
        }.get(key, default)
        mock_email_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        assert len(service.recipients) == 2
        assert 'admin@example.com' in service.recipients

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_load_recipients(self, mock_email_varmgr, mock_notifier_varmgr):
        """Charge les destinataires"""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: {
            'amue_report_recipients': '  user1@test.com , user2@test.com  ',
        }.get(key, default)
        mock_email_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        assert len(service.recipients) == 2
        assert 'user1@test.com' in service.recipients
        assert 'user2@test.com' in service.recipients

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    @patch('common.infrastructure.notifications.email_service.smtplib.SMTP')
    def test_notify_error(self, mock_smtp, mock_email_varmgr, mock_notifier_varmgr):
        """Envoi notification d'erreur"""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: {
            'amue_report_recipients': 'admin@example.com',
        }.get(key, default)
        mock_notifier_varmgr.set.return_value = True
        mock_email_varmgr.get.side_effect = lambda key, default=None: default
        mock_server = MagicMock()
        mock_smtp.return_value.__enter__.return_value = mock_server

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        error_data = {
            'dag_id': 'test_dag',
            'task_id': 'test_task',
            'error_message': 'Test error message',
            'error_type': 'TestError'
        }

        result = service.notify_error(error_data)

        assert result is True
        mock_server.sendmail.assert_called_once()

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_build_error_context(self, mock_email_varmgr, mock_notifier_varmgr):
        """Construction du contexte d'erreur"""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: default
        mock_email_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        data = {
            'dag_id': 'test_dag',
            'task_id': 'test_task',
            'error_message': 'Test error',
            'error_type': 'TestError'
        }

        context = service._build_error_context(data)

        assert context['dag_id'] == 'test_dag'
        assert context['task_id'] == 'test_task'
        assert context['error_message'] == 'Test error'
        assert context['error_type'] == 'TestError'
        assert context['status'] == 'failed'

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_build_error_subject(self, mock_email_varmgr, mock_notifier_varmgr):
        """Construction du sujet d'erreur"""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: default
        mock_email_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        context = {
            'dag_id': 'test_dag',
            'task_id': 'test_task'
        }

        subject = service._build_error_subject(context)

        assert '[ERREUR]' in subject
        assert 'test_dag' in subject

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_build_error_subject_override(self, mock_email_varmgr, mock_notifier_varmgr):
        """La variable Airflow amue_mail_subject_error surcharge le sujet par défaut."""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: default
        mock_email_varmgr.get.side_effect = lambda key, default=None: (
            'Alerte perso pour {dag_id}' if key == 'amue_mail_subject_error' else default
        )

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        subject = service._build_error_subject({'dag_id': 'test_dag'})

        assert subject == 'Alerte perso pour test_dag'

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_build_success_subject_default(self, mock_email_varmgr, mock_notifier_varmgr):
        """Construction du sujet de succès (gabarit par défaut)."""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: default
        mock_email_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        context = {
            'dag_id': 'test_dag',
            'tables_imported': [{'table_name': 'csks'}, {'table_name': 'prps'}],
            'total_rows': 1500,
        }

        subject = service._build_success_subject(context)

        assert '[SUCCÈS]' in subject
        assert '2 table(s)' in subject
        assert '1,500' in subject

    @patch('amue.infrastructure.notifications.notifier.VarMgr')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_build_success_subject_override(self, mock_email_varmgr, mock_notifier_varmgr):
        """La variable Airflow amue_mail_subject_success surcharge le sujet par défaut."""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: default
        mock_email_varmgr.get.side_effect = lambda key, default=None: (
            '{tables_count} table(s) importée(s) pour {dag_id}' if key == 'amue_mail_subject_success' else default
        )

        from amue.infrastructure.notifications.notifier import NotificationService

        service = NotificationService()

        subject = service._build_success_subject({
            'dag_id': 'test_dag',
            'tables_imported': [{'table_name': 'csks'}],
            'total_rows': 10,
        })

        assert subject == '1 table(s) importée(s) pour test_dag'


def _make_service(mock_notifier_varmgr, mock_shared_varmgr):
    """
    NotificationService avec destinataires mockés (recipients loading) et
    EmailService mocké en injection — seule frontière mockée, le reste
    (contexte, sujet personnalisable, rendu Jinja) s'exécute réellement.
    """
    mock_notifier_varmgr.get.side_effect = lambda key, default=None: {
        'amue_report_recipients': 'admin@example.com',
    }.get(key, default)
    mock_shared_varmgr.get.side_effect = lambda key, default=None: default

    from amue.infrastructure.notifications.notifier import NotificationService

    mock_email_service = MagicMock()
    mock_email_service.send.return_value = True
    service = NotificationService(email_service=mock_email_service)
    return service, mock_email_service


@patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
@patch('amue.infrastructure.notifications.notifier.VarMgr')
class TestNotificationServiceSpecializedNotifications:
    """
    Exerce les 8 notify_* spécialisés à travers l'interface réelle de
    BaseNotificationService (contexte, sujet, rendu Jinja) — jusqu'ici
    uniquement testés via un mock de NotificationService au niveau task.
    """

    def test_notify_sync_success(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_sync_success({
            'tables_imported': [{'table_name': 'CSKS', 'rows_inserted': 100}],
            'tables_failed': 0,
            'sync_source': 'splus_blue',
            'sync_target': 'splus_green',
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'Synchronisation AMUE' in email.subject
        assert 'splus_blue' in email.html_content
        assert 'splus_green' in email.html_content
        assert 'CSKS' in email.html_content

    def test_notify_rollback_success(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_rollback_success({
            'previous_active': 'splus_green',
            'new_active': 'splus_blue',
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'Rollback AMUE' in email.subject
        assert 'splus_green' in email.html_content
        assert 'splus_blue' in email.html_content

    def test_notify_refresh_views_success_partial(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_refresh_views_success({
            'ok': 3,
            'ko': 1,
            'target_schema': 'splus_blue',
            'files_processed': ['10_v_ok.sql'],
            'files_failed': [{'filename': '20_v_bad.sql', 'error': 'syntax error'}],
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert '(partiel)' in email.subject
        assert 'v_bad' in email.html_content
        assert 'syntax error' in email.html_content

    def test_notify_discovery_success(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_discovery_success({
            'added': ['CSKS'],
            'unknown': ['ZZZZ'],
            'available': 10,
            'new': 2,
            'setup_triggered': True,
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'Découverte de tables AMUE' in email.subject
        assert 'CSKS' in email.html_content
        assert 'ZZZZ' in email.html_content

    def test_notify_status_report(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_status_report({
            'active_schema': 'splus_green',
            'inactive_schema': 'splus_blue',
            'lock_info': None,
            'last_successful_run': '2026-01-01T00:00:00',
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'État système AMUE' in email.subject
        assert 'splus_green' in email.html_content
        assert 'splus_blue' in email.html_content

    def test_notify_table_manage_success(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_table_manage_success({
            'table': 'CSKS',
            'action': 'disable',
            'detail': 'Désactivée avec succès',
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'Gestion de table AMUE' in email.subject
        assert 'CSKS' in email.subject
        assert 'CSKS' in email.html_content
        assert 'Désactivation' in email.html_content

    def test_notify_switch_custom_views_ko(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_switch_custom_views_ko({
            'ko': 2,
            'target_schema': 'splus_green',
            'files_failed': [{'filename': '15_v_broken.sql', 'error': 'permission denied'}],
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'vue(s) custom KO' in email.subject
        assert 'v_broken' in email.html_content
        assert 'permission denied' in email.html_content

    def test_notify_setup_error(self, mock_notifier_varmgr, mock_shared_varmgr):
        service, email_service = _make_service(mock_notifier_varmgr, mock_shared_varmgr)

        result = service.notify_setup_error({
            'tables_blocked': [{'table_name': 'CSKS', 'fp_api_changed': True}],
            'tables_error': [{'table_name': 'BUKRS', 'error': 'timeout'}],
        })

        assert result is True
        email = email_service.send.call_args[0][0]
        assert 'Setup AMUE' in email.subject
        assert 'CSKS' in email.html_content
        assert 'BUKRS' in email.html_content
        assert 'timeout' in email.html_content


@patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
@patch('amue.infrastructure.notifications.notifier.VarMgr')
class TestNotifyCustomViewsValidation:
    """
    notify_custom_views_validation() utilise une variable Airflow dédiée
    (`amue_validate_views_recipients`), distincte de `amue_report_recipients`
    (self.recipients) utilisée par toutes les autres notifications.
    """

    def test_sends_to_dedicated_recipients_variable(self, mock_notifier_varmgr, mock_shared_varmgr):
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: {
            'amue_report_recipients': 'generic@example.com',
            'amue_validate_views_recipients': 'views-owner@example.com',
        }.get(key, default)
        mock_shared_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        mock_email_service = MagicMock()
        mock_email_service.send.return_value = True
        service = NotificationService(email_service=mock_email_service)

        result = service.notify_custom_views_validation({
            'ok': 2,
            'ko': 1,
            'target_schema': 'splus_blue',
            'files_processed': ['10_v_ok.sql'],
            'files_failed': [{'filename': '20_v_bad.sql', 'error': 'colonne inconnue: foo'}],
        })

        assert result is True
        email = mock_email_service.send.call_args[0][0]
        assert email.to == ['views-owner@example.com']
        assert 'v_bad' in email.html_content
        assert 'colonne inconnue: foo' in email.html_content

    def test_no_recipients_configured_skips_send(self, mock_notifier_varmgr, mock_shared_varmgr):
        """Aucun envoi si `amue_validate_views_recipients` n'est pas configurée,
        même si `amue_report_recipients` l'est (variables indépendantes)."""
        mock_notifier_varmgr.get.side_effect = lambda key, default=None: {
            'amue_report_recipients': 'generic@example.com',
        }.get(key, default)
        mock_shared_varmgr.get.side_effect = lambda key, default=None: default

        from amue.infrastructure.notifications.notifier import NotificationService

        mock_email_service = MagicMock()
        service = NotificationService(email_service=mock_email_service)

        result = service.notify_custom_views_validation({'ok': 1, 'ko': 0})

        assert result is False
        mock_email_service.send.assert_not_called()
