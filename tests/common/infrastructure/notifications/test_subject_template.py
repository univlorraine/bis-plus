"""Tests unitaires pour le rendu paramétrable des sujets d'email."""
from unittest.mock import patch


class TestRenderSubject:
    """Tests pour render_subject()."""

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_uses_fallback_when_variable_not_set(self, mock_varmgr):
        """Sans variable Airflow définie, le sujet par défaut est utilisé."""
        mock_varmgr.get.side_effect = lambda key, default=None: default

        from common.infrastructure.notifications.subject_template import render_subject

        subject = render_subject('amue_mail_subject_error', {'dag_id': 'd1'}, 'FALLBACK')

        assert subject == 'FALLBACK'

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_uses_custom_template_when_defined(self, mock_varmgr):
        """La variable Airflow surcharge le sujet par défaut."""
        mock_varmgr.get.side_effect = lambda key, default=None: (
            'Mon sujet perso - {dag_id} - {date}' if key == 'amue_mail_subject_error' else default
        )

        from common.infrastructure.notifications.subject_template import render_subject

        subject = render_subject(
            'amue_mail_subject_error',
            {'dag_id': 'd1', 'date': '2026-10-12 10:00'},
            'FALLBACK',
        )

        assert subject == 'Mon sujet perso - d1 - 2026-10-12 10:00'

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_falls_back_on_invalid_placeholder(self, mock_varmgr):
        """Un gabarit avec un placeholder inconnu retombe sur le sujet par défaut
        au lieu de faire échouer l'envoi de la notification."""
        mock_varmgr.get.side_effect = lambda key, default=None: (
            'Sujet avec {placeholder_inexistant}' if key == 'amue_mail_subject_error' else default
        )

        from common.infrastructure.notifications.subject_template import render_subject

        subject = render_subject('amue_mail_subject_error', {'dag_id': 'd1'}, 'FALLBACK')

        assert subject == 'FALLBACK'
