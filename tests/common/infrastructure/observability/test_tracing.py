# tests/common/infrastructure/observability/test_tracing.py
"""Tests unitaires pour les helpers de tracing (correlation ID, mémoire, timing)."""
import re
import time
from datetime import date, datetime
from unittest.mock import patch

from common.infrastructure.observability.tracing import (
    MemoryTracker,
    OperationTimer,
    TimingResult,
    TracingContext,
    generate_correlation_id,
    generate_run_id,
    log_with_correlation,
    to_iso_str,
    trace_operation,
)


class TestToIsoStr:
    def test_none_returns_none(self):
        assert to_iso_str(None) is None

    def test_datetime_uses_isoformat(self):
        assert to_iso_str(datetime(2026, 1, 1, 10, 0)) == '2026-01-01T10:00:00'

    def test_date_uses_isoformat(self):
        assert to_iso_str(date(2026, 1, 1)) == '2026-01-01'

    def test_plain_value_falls_back_to_str(self):
        assert to_iso_str(42) == '42'


class TestGenerateCorrelationId:
    def test_without_prefix_is_8_chars(self):
        cid = generate_correlation_id()
        assert len(cid) == 8

    def test_with_prefix(self):
        cid = generate_correlation_id('import')
        assert cid.startswith('import-')
        assert len(cid) == len('import-') + 8

    def test_ids_are_unique(self):
        assert generate_correlation_id() != generate_correlation_id()


class TestGenerateRunId:
    def test_matches_expected_format(self):
        run_id = generate_run_id()
        assert re.match(r'^\d{8}-\d{6}-[0-9a-f]{4}$', run_id)


class TestMemoryTracker:
    def test_current_and_peak_zero_before_start(self):
        tracker = MemoryTracker("op")
        assert tracker.current_mb == 0
        assert tracker.peak_mb == 0

    def test_start_sets_started_flag(self):
        tracker = MemoryTracker("op")
        tracker.start()
        assert tracker.started is True

    def test_stop_without_start_is_noop(self):
        tracker = MemoryTracker("op")
        tracker.stop()  # ne doit pas lever
        assert tracker.started is False

    def test_stop_appends_final_snapshot(self):
        tracker = MemoryTracker("op")
        tracker.start()
        tracker.stop()
        assert len(tracker.snapshots) == 1
        assert tracker.snapshots[0].label == 'final'
        assert tracker.started is False

    def test_snapshot_auto_starts_if_needed(self):
        tracker = MemoryTracker("op")
        snap = tracker.snapshot("mid")
        assert tracker.started is True
        assert snap.label == 'mid'

    def test_context_manager_starts_and_stops(self):
        with MemoryTracker("op") as tracker:
            assert tracker.started is True
        assert tracker.started is False

    def test_current_mb_after_start_is_nonnegative(self):
        with MemoryTracker("op") as tracker:
            assert tracker.current_mb >= 0
            assert tracker.peak_mb >= 0


class TestTimingResultDurationHuman:
    def test_milliseconds(self):
        result = TimingResult(operation='x', start_time=datetime.now(), duration_seconds=0.25)
        assert result.duration_human == '250ms'

    def test_seconds(self):
        result = TimingResult(operation='x', start_time=datetime.now(), duration_seconds=12.3)
        assert result.duration_human == '12.3s'

    def test_minutes_and_seconds(self):
        result = TimingResult(operation='x', start_time=datetime.now(), duration_seconds=125)
        assert result.duration_human == '2m5s'

    def test_hours_and_minutes(self):
        result = TimingResult(operation='x', start_time=datetime.now(), duration_seconds=3725)
        assert result.duration_human == '1h2m'


class TestOperationTimer:
    def test_stop_without_start_auto_starts(self):
        timer = OperationTimer("op")
        result = timer.stop()
        assert result.operation == 'op'
        assert result.duration_seconds >= 0

    def test_duration_seconds_before_start_uses_live_elapsed(self):
        """Avant tout start(), self.result est None : la propriété retombe sur l'horloge live."""
        timer = OperationTimer("op")
        assert timer.duration_seconds > 0  # time.perf_counter() - 0

    def test_duration_human_before_start(self):
        """Avant tout start(), self.result est None : construit un TimingResult à la volée."""
        timer = OperationTimer("op")
        assert re.match(r'^\d+(ms|(\.\d+s)|h\d+m|m\d+s)$', timer.duration_human)

    def test_context_manager_measures_duration(self):
        with OperationTimer("op") as timer:
            time.sleep(0.01)
        assert timer.result is not None
        assert timer.result.duration_seconds > 0
        assert timer.result.end_time is not None


class TestTracingContext:
    def test_start_sets_started_and_logs(self):
        ctx = TracingContext(operation='import_csks')
        ctx.start()
        assert ctx._started is True

    def test_stop_without_start_is_noop(self):
        ctx = TracingContext(operation='import_csks')
        ctx.stop()  # ne doit pas lever
        assert ctx._started is False

    def test_add_metadata(self):
        ctx = TracingContext(operation='op')
        ctx.add_metadata('rows', 100)
        assert ctx.metadata == {'rows': 100}

    def test_summary_contains_expected_keys(self):
        with TracingContext(operation='op') as ctx:
            ctx.add_metadata('rows', 10)

        summary = ctx.summary()
        assert summary['operation'] == 'op'
        assert summary['correlation_id'] == ctx.correlation_id
        assert summary['metadata'] == {'rows': 10}
        assert 'duration_human' in summary

    def test_duration_and_peak_memory_zero_without_trackers(self):
        ctx = TracingContext(operation='op')
        ctx._timer = None
        ctx._memory_tracker = None
        assert ctx.duration_seconds == 0
        assert ctx.peak_memory_mb == 0

    def test_context_manager_records_error_metadata_on_exception(self):
        try:
            with TracingContext(operation='op') as ctx:
                raise ValueError("boom")
        except ValueError:
            pass

        assert ctx.metadata['error'] == 'boom'
        assert ctx.metadata['error_type'] == 'ValueError'
        assert ctx._started is False

    @patch('common.infrastructure.observability.structured_logging.is_enabled', return_value=False)
    def test_skips_structlog_binding_when_disabled(self, mock_is_enabled):
        with TracingContext(operation='op') as ctx:
            assert getattr(ctx, '_structlog_tokens', None) is None

    def test_binds_and_resets_structlog_contextvars_when_enabled(self):
        """structlog est une dépendance du projet : is_enabled() réel renvoie True."""
        with TracingContext(operation='op') as ctx:
            assert ctx._structlog_tokens is not None
        assert ctx._structlog_tokens is None

    def test_parent_correlation_id_defaults_to_none(self):
        ctx = TracingContext(operation='op')
        assert ctx.parent_correlation_id is None

    def test_accepts_explicit_correlation_id(self):
        ctx = TracingContext(operation='op', correlation_id='fixed-id')
        assert ctx.correlation_id == 'fixed-id'


class TestLogWithCorrelation:
    def test_prefixes_message_with_correlation_id(self):
        calls = []

        class FakeLogger:
            def info(self, message, **kwargs):
                calls.append((message, kwargs))

        log_with_correlation(FakeLogger(), 'info', 'hello', correlation_id='abc123')

        assert calls == [('[abc123] hello', {})]

    def test_no_prefix_without_correlation_id(self):
        calls = []

        class FakeLogger:
            def warning(self, message, **kwargs):
                calls.append(message)

            def info(self, message, **kwargs):
                pass  # getattr(obj, level, logger.info) évalue toujours ce fallback

        log_with_correlation(FakeLogger(), 'warning', 'hello')

        assert calls == ['hello']

    def test_unknown_level_falls_back_to_info(self):
        calls = []

        class FakeLogger:
            def info(self, message, **kwargs):
                calls.append(message)

        log_with_correlation(FakeLogger(), 'bogus_level', 'hello')

        assert calls == ['hello']


class TestTraceOperation:
    def test_yields_correlation_id_and_timer(self):
        with trace_operation('op') as (cid, timer):
            assert isinstance(cid, str)
            assert isinstance(timer, OperationTimer)

    def test_uses_explicit_correlation_id(self):
        with trace_operation('op', correlation_id='fixed') as (cid, timer):
            assert cid == 'fixed'

    def test_stops_timer_even_on_exception(self):
        timer_ref = {}
        try:
            with trace_operation('op') as (cid, timer):
                timer_ref['timer'] = timer
                raise ValueError("boom")
        except ValueError:
            pass

        assert timer_ref['timer'].result.end_time is not None
