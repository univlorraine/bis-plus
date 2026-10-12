# common/notifications/jinja_env.py
"""Layer: infrastructure

Environnement Jinja2 partagé pour le rendu des templates HTML d'email
(AMUE + ECC + common). Remplace progressivement les gabarits construits
en f-strings Python dans les classes `*Templates`.

Un seul Environment, avec un FileSystemLoader qui cherche dans les trois
répertoires `templates/` (common, amue, ecc) : un template de l'un peut donc
`{% extends %}` ou `{% import %}` un template de l'autre (ex. `_layout.html.j2`
et `_macros.html.j2`, définis dans common, utilisés par les templates amue/ecc).
"""
from pathlib import Path

from jinja2 import Environment, FileSystemLoader, select_autoescape
from markupsafe import Markup, escape

_PLUGINS_DIR = Path(__file__).resolve().parents[3]

_SEARCH_DIRS = [
    str(_PLUGINS_DIR / 'common' / 'infrastructure' / 'notifications' / 'templates'),
    str(_PLUGINS_DIR / 'amue' / 'infrastructure' / 'notifications' / 'templates'),
    str(_PLUGINS_DIR / 'ecc' / 'infrastructure' / 'notifications' / 'templates'),
]


def _nl2br(value) -> Markup:
    """Échappe le HTML dangereux puis convertit les retours à la ligne en <br>.

    Reproduit le comportement de l'ancien `BaseTemplates.escape_html()` sous
    forme de filtre Jinja, pour les champs texte libre (messages d'erreur,
    extraits de stacktrace, diffs) qui doivent rester lisibles hors d'un bloc
    `white-space: pre-wrap`.
    """
    if not value:
        return Markup('')
    return Markup(str(escape(str(value))).replace('\n', '<br>\n'))


_env = Environment(
    loader=FileSystemLoader(_SEARCH_DIRS),
    autoescape=select_autoescape(['html', 'j2']),
    trim_blocks=True,
    lstrip_blocks=True,
)
_env.filters['nl2br'] = _nl2br


def get_env() -> Environment:
    return _env


def render_template(template_name: str, **context) -> str:
    """Rend un template nommé avec le contexte donné (voir get_env() pour l'accès direct)."""
    return _env.get_template(template_name).render(**context)
