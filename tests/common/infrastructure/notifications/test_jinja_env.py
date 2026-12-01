# tests/common/infrastructure/notifications/test_jinja_env.py
"""Tests unitaires pour l'environnement Jinja2 partagé."""
from jinja2 import Environment
from markupsafe import Markup

from common.infrastructure.notifications.jinja_env import _nl2br, get_env


class TestNl2Br:
    def test_empty_value_returns_empty_markup(self):
        result = _nl2br('')
        assert result == Markup('')

    def test_none_returns_empty_markup(self):
        result = _nl2br(None)
        assert result == Markup('')

    def test_escapes_html_and_converts_newlines(self):
        result = _nl2br('<script>\nalert(1)')
        assert '&lt;script&gt;' in result
        assert '<br>\n' in result


class TestGetEnv:
    def test_returns_configured_environment(self):
        env = get_env()
        assert isinstance(env, Environment)
        assert 'nl2br' in env.filters

    def test_returns_same_instance_each_call(self):
        assert get_env() is get_env()
