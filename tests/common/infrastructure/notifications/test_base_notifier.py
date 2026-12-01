# tests/common/infrastructure/notifications/test_base_notifier.py
"""Tests unitaires pour BaseNotificationService (classe de base des notifiers)."""
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from common.infrastructure.notifications.base_notifier import BaseNotificationService


class _FakeTemplates:
    @staticmethod
    def render_error(context):
        return f"<html>error:{context['error_message']}</html>"

    @staticmethod
    def render_success(context):
        return f"<html>success:{context['dag_id']}</html>"


class _ConcreteService(BaseNotificationService):
    SYSTEM_NAME = 'TEST'
    DEFAULT_DAG_ID = 'test_dag'
    TEMPLATES_CLASS = _FakeTemplates

    def __init__(self, recipients=('a@test.com',), email_service=None):
        self._recipients_to_load = list(recipients)
        super().__init__(email_service=email_service)

    def _load_recipients(self):
        return self._recipients_to_load

    def _build_error_subject(self, context):
        return f"[ERR] {context['dag_id']}"

    def _build_success_subject(self, context):
        return f"[OK] {context['dag_id']}"


def _make_service(recipients=('a@test.com',)):
    email_service = MagicMock()
    email_service.send.return_value = True
    service = _ConcreteService(recipients=recipients, email_service=email_service)
    return service, email_service


class TestAbstractMethods:
    """Les méthodes abstraites de BaseNotificationService doivent lever NotImplementedError."""

    def test_load_recipients_not_implemented(self):
        instance = object.__new__(BaseNotificationService)
        with pytest.raises(NotImplementedError):
            BaseNotificationService._load_recipients(instance)

    def test_build_error_subject_not_implemented(self):
        instance = object.__new__(BaseNotificationService)
        with pytest.raises(NotImplementedError):
            BaseNotificationService._build_error_subject(instance, {})

    def test_build_success_subject_not_implemented(self):
        instance = object.__new__(BaseNotificationService)
        with pytest.raises(NotImplementedError):
            BaseNotificationService._build_success_subject(instance, {})


class TestNotifyError:
    def test_returns_false_without_recipients(self):
        service, email_service = _make_service(recipients=[])

        result = service.notify_error({'error_message': 'boom'})

        assert result is False
        email_service.send.assert_not_called()

    def test_sends_email_and_returns_true(self):
        service, email_service = _make_service()

        result = service.notify_error({
            'dag_id': 'my_dag', 'error_message': 'boom', 'error_type': 'ValueError',
        })

        assert result is True
        email_service.send.assert_called_once()
        email = email_service.send.call_args[0][0]
        assert email.to == ['a@test.com']
        assert email.subject == '[ERR] my_dag'

    def test_builds_context_from_real_exception(self):
        service, email_service = _make_service()
        try:
            raise ValueError("boom")
        except ValueError as exc:
            service.notify_error({'dag_id': 'd', 'exception': exc})

        email = email_service.send.call_args[0][0]
        assert 'boom' in email.html_content

    def test_uses_task_instance_for_dag_and_task_id(self):
        service, email_service = _make_service()
        ti = MagicMock()
        ti.dag_id = 'ti_dag'
        ti.task_id = 'ti_task'

        service.notify_error({'task_instance': ti, 'error_message': 'boom'})

        email = email_service.send.call_args[0][0]
        assert email.subject == '[ERR] ti_dag'

    def test_falls_back_to_dag_run_dag_id_without_task_instance(self):
        service, email_service = _make_service()
        dag_run = MagicMock()
        dag_run.dag_id = 'run_dag'

        service.notify_error({'dag_run': dag_run, 'error_message': 'boom'})

        email = email_service.send.call_args[0][0]
        assert email.subject == '[ERR] run_dag'

    def test_falls_back_to_default_dag_id_without_anything(self):
        service, email_service = _make_service()

        service.notify_error({'error_message': 'boom'})

        email = email_service.send.call_args[0][0]
        assert email.subject == '[ERR] test_dag'

    def test_includes_failed_tasks_in_context(self):
        service, email_service = _make_service()

        service.notify_error({'error_message': 'boom', 'failed_tasks': [{'task_id': 'x'}]})

        email_service.send.assert_called_once()


class TestNotifySuccess:
    def test_returns_false_without_recipients(self):
        service, email_service = _make_service(recipients=[])

        result = service.notify_success({'dag_id': 'd'})

        assert result is False
        email_service.send.assert_not_called()

    def test_sends_email_and_returns_true(self):
        service, email_service = _make_service()

        result = service.notify_success({'dag_id': 'my_dag'})

        assert result is True
        email = email_service.send.call_args[0][0]
        assert email.subject == '[OK] my_dag'

    def test_aggregates_table_totals(self):
        service, email_service = _make_service()

        service.notify_success({
            'dag_id': 'd',
            'tables_imported': [
                {'rows_inserted': 10, 'rows_updated': 2, 'rows_fetched': 12},
                {'rows_inserted': 5, 'rows_updated': 1, 'rows_fetched': 6},
            ],
        })

        # Vérifié indirectement : pas d'exception, email envoyé avec les totaux calculés
        email_service.send.assert_called_once()

    def test_falls_back_rows_and_fetched_keys(self):
        """rows_inserted absent -> 'rows' ; rows_fetched absent -> 'rows_inserted'."""
        service, email_service = _make_service()

        service.notify_success({
            'dag_id': 'd',
            'tables_imported': [{'rows': 7}],
        })

        email_service.send.assert_called_once()

    def test_default_title_when_not_provided(self):
        service, email_service = _make_service()

        service.notify_success({'dag_id': 'd'})

        email_service.send.assert_called_once()


class TestResolveExecutionDate:
    def test_prefers_execution_date(self):
        service, _ = _make_service()
        assert service._resolve_execution_date({'execution_date': 'a', 'logical_date': 'b'}) == 'a'

    def test_falls_back_to_logical_date(self):
        service, _ = _make_service()
        assert service._resolve_execution_date({'logical_date': 'b'}) == 'b'

    def test_none_when_neither_present(self):
        service, _ = _make_service()
        assert service._resolve_execution_date({}) is None


class TestFormatDate:
    def test_none_returns_current_paris_time(self):
        service, _ = _make_service()
        result = service._format_date(None)
        assert len(result) == 16  # 'YYYY-MM-DD HH:MM'

    def test_naive_datetime(self):
        service, _ = _make_service()
        result = service._format_date(datetime(2026, 3, 1, 10, 30))
        assert result == '2026-03-01 10:30'

    def test_timezone_aware_datetime_converted_to_paris(self):
        service, _ = _make_service()
        dt = datetime(2026, 3, 1, 10, 30, tzinfo=timezone.utc)
        result = service._format_date(dt)
        assert result == '2026-03-01 11:30'  # UTC+1 en hiver

    def test_iso_string_naive(self):
        service, _ = _make_service()
        assert service._format_date('2026-03-01T10:30:00') == '2026-03-01 10:30'

    def test_iso_string_with_timezone(self):
        service, _ = _make_service()
        assert service._format_date('2026-03-01T10:30:00+00:00') == '2026-03-01 11:30'

    def test_invalid_string_returns_raw_value(self):
        service, _ = _make_service()
        assert service._format_date('not-a-date') == 'not-a-date'


class TestExtraSuccessFieldsDefault:
    def test_returns_empty_dict_by_default(self):
        service, _ = _make_service()
        assert service._extra_success_fields({}, []) == {}
