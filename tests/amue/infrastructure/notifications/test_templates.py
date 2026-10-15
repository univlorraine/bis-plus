"""Tests pour NotificationTemplates (succès AMUE)."""


class TestNotificationTemplates:
    """Tests pour NotificationTemplates"""

    def test_escape_html(self):
        """Echappement HTML"""
        from amue.infrastructure.notifications.templates import NotificationTemplates

        text = '<script>alert("XSS")</script>'
        escaped = NotificationTemplates.escape_html(text)

        assert '<' not in escaped
        assert '>' not in escaped
        assert '&lt;' in escaped
        assert '&gt;' in escaped

    def test_render_error(self):
        """Rendu du template d'erreur"""
        from amue.infrastructure.notifications.templates import NotificationTemplates

        context = {
            'title': 'Erreur Test',
            'subtitle': '2024-01-15',
            'dag_id': 'test_dag',
            'task_id': 'test_task',
            'error_message': 'Test error message',
            'error_type': 'TestError',
            'status': 'failed'
        }

        html = NotificationTemplates.render_error(context)

        assert 'test_dag' in html
        assert 'test_task' in html
        assert 'Test error message' in html
        assert 'TestError' in html
        assert 'failed' in html

    def test_render_success(self):
        """Rendu du template de succes"""
        from amue.infrastructure.notifications.templates import NotificationTemplates

        context = {
            'title': 'Import Reussi',
            'subtitle': '2024-01-15',
            'dag_id': 'test_dag',
            'execution_date': '2024-01-15',
            'duration': '5m 30s',
            'tables_imported': [
                {'table_name': 'TABLE1', 'rows_fetched': 100, 'rows_inserted': 100, 'status': 'success'}
            ],
            'total_rows': 100,
            'total_fetched': 100
        }

        html = NotificationTemplates.render_success(context)

        assert 'test_dag' in html
        assert 'TABLE1' in html
        assert '100' in html
