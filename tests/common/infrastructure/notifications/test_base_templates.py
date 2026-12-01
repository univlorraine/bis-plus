"""Tests pour BaseTemplates.build_info_grid et header_color."""
from unittest.mock import patch

from common.infrastructure.notifications.base_templates import BaseTemplates


class TestBuildInfoGrid:
    def test_renders_label_value_pairs(self):
        html = BaseTemplates.build_info_grid([('DAG :', 'amue_import')])
        assert '<div class="info-label">DAG :</div>' in html
        assert '<div class="info-value">amue_import</div>' in html

    def test_renders_multiple_pairs_in_order(self):
        html = BaseTemplates.build_info_grid([
            ('A :', '1'),
            ('B :', '2'),
        ])
        assert html.index('A :') < html.index('B :')

    def test_value_not_escaped_allows_raw_html(self):
        html = BaseTemplates.build_info_grid([('Statut :', '<span class="badge">ok</span>')])
        assert '<span class="badge">ok</span>' in html

    def test_empty_list_returns_empty_string(self):
        assert BaseTemplates.build_info_grid([]) == ''


class TestEscapeHtml:
    """Tests pour BaseTemplates.escape_html()."""

    def test_empty_string_returns_empty_string(self):
        assert BaseTemplates.escape_html('') == ''

    def test_none_returns_empty_string(self):
        assert BaseTemplates.escape_html(None) == ''

    def test_escapes_dangerous_characters(self):
        result = BaseTemplates.escape_html('<script>alert("x")</script>')
        assert '<script>' not in result
        assert '&lt;script&gt;' in result


class TestHeaderColor:
    """Tests pour BaseTemplates.header_color()."""

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_uses_default_when_variable_not_set(self, mock_varmgr):
        mock_varmgr.get.side_effect = lambda key, default=None: default

        assert BaseTemplates.header_color('error') == BaseTemplates._DEFAULT_HEADER_COLORS['error']
        assert BaseTemplates.header_color('success') == BaseTemplates._DEFAULT_HEADER_COLORS['success']

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_uses_custom_color_when_defined(self, mock_varmgr):
        mock_varmgr.get.side_effect = lambda key, default=None: (
            '#000000' if key == 'mail_color_error' else default
        )

        assert BaseTemplates.header_color('error') == '#000000'
        # Les autres couleurs ne sont pas affectées par la surcharge de 'error'
        assert BaseTemplates.header_color('success') == BaseTemplates._DEFAULT_HEADER_COLORS['success']

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_falls_back_on_empty_variable(self, mock_varmgr):
        """Une variable définie mais vide ('') retombe sur la couleur par défaut."""
        mock_varmgr.get.side_effect = lambda key, default=None: (
            '' if key == 'mail_color_warning' else default
        )

        assert BaseTemplates.header_color('warning') == BaseTemplates._DEFAULT_HEADER_COLORS['warning']
