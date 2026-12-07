# tests/amue/infrastructure/notifications/test_templates_setup.py
"""Tests unitaires pour SetupTemplates (template d'email setup incomplet)."""
from amue.infrastructure.notifications.templates_setup import SetupTemplates, _fp_badge


class TestFpBadge:
    def test_true_renders_error_badge(self):
        assert 'badge-error' in _fp_badge(True)
        assert 'modifié' in _fp_badge(True)

    def test_false_renders_success_badge(self):
        assert 'badge-success' in _fp_badge(False)
        assert 'inchangé' in _fp_badge(False)

    def test_none_renders_na(self):
        assert 'N/A' in _fp_badge(None)


class TestRenderSetupErrorCauseDetection:
    def test_both_fingerprints_changed(self):
        html = SetupTemplates.render_setup_error({
            'tables_blocked': [{'table_name': 'CSKS', 'fp_api_changed': True, 'fp_local_changed': True}],
            'tables_error': [],
        })
        assert 'Colonnes ajoutées' in html

    def test_only_local_fingerprint_changed(self):
        html = SetupTemplates.render_setup_error({
            'tables_blocked': [{'table_name': 'CSKS', 'fp_api_changed': False, 'fp_local_changed': True}],
            'tables_error': [],
        })
        assert 'Clés primaires UL ou types PG modifiés' in html

    def test_fallback_to_error_field_when_no_fingerprint_flags(self):
        html = SetupTemplates.render_setup_error({
            'tables_blocked': [{'table_name': 'CSKS', 'error': 'table absente'}],
            'tables_error': [],
        })
        assert 'table absente' in html

    def test_fallback_to_structure_modifiee_without_error_field(self):
        html = SetupTemplates.render_setup_error({
            'tables_blocked': [{'table_name': 'CSKS'}],
            'tables_error': [],
        })
        assert 'Structure modifiée' in html


class TestRenderSetupErrorSummary:
    def test_includes_blocked_and_error_counts(self):
        html = SetupTemplates.render_setup_error({
            'tables_blocked': [{'table_name': 'CSKS', 'fp_api_changed': True}],
            'tables_error': [{'table_name': 'BUKRS', 'error': 'timeout'}],
            'dag_id': 'amue_table_setup',
        })
        assert 'CSKS' in html
        assert 'BUKRS' in html
        assert 'timeout' in html
        assert 'amue_table_setup' in html
