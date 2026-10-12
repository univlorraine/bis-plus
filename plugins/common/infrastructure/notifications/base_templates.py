"""
Layer: infrastructure

Helpers HTML partagés par tous les templates de notification (styles et mise
en page communs vivent désormais dans templates/_layout.html.j2 et
templates/_macros.html.j2, rendus via jinja_env.render_template()).

Module générique (AMUE / ECC) : ne contient aucune logique métier liée à
un plugin. Les classes spécifiques (ErrorTemplates AMUE, ECCNotificationTemplates)
en héritent.
"""


class BaseTemplates:
    """
    Classe de base avec les helpers HTML réutilisables (couleurs de header,
    échappement, construction d'info-grid) partagés par les classes de
    templates AMUE/ECC.
    """

    # Couleurs des headers (valeurs par défaut — surchargeables via header_color())
    _DEFAULT_HEADER_COLORS = {
        'error':    "linear-gradient(135deg, #f44336 0%, #d32f2f 100%)",
        'success':  "linear-gradient(135deg, #4CAF50 0%, #388E3C 100%)",
        'sync':     "linear-gradient(135deg, #2196F3 0%, #1565C0 100%)",
        'rollback': "linear-gradient(135deg, #FF9800 0%, #F57C00 100%)",
        'warning':  "linear-gradient(135deg, #FF9800 0%, #F57C00 100%)",
    }

    @classmethod
    def header_color(cls, kind: str) -> str:
        """
        Couleur de header pour `kind` ('error', 'success', 'sync', 'rollback'
        ou 'warning'), surchargeable site par site via la variable Airflow
        `mail_color_{kind}` (ex. "mail_color_error").

        La variable attend une valeur CSS `background` valide (couleur unie
        ex. "#c62828" ou gradient ex. "linear-gradient(135deg, #000 0%, #fff 100%)").
        Variable absente ou vide → couleur par défaut, aucune régression.
        """
        # Import local pour rester patchable au même endroit que les autres
        # accès VarMgr du module (cf. subject_template.render_subject).
        from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr

        default = cls._DEFAULT_HEADER_COLORS[kind]
        return VarMgr.get(f'mail_color_{kind}', default=default) or default

    @staticmethod
    def escape_html(text: str) -> str:
        """Échappe les caractères HTML dangereux."""
        if not text:
            return ''
        return (str(text)
                .replace('&', '&amp;')
                .replace('<', '&lt;')
                .replace('>', '&gt;')
                .replace('"', '&quot;')
                .replace("'", '&#x27;')
                .replace('\n', '<br>'))

    @staticmethod
    def build_info_grid(items: 'list[tuple[str, str]]') -> str:
        """Construit les paires <div class="info-label">/<div class="info-value"> d'un info-grid.

        Args:
            items: liste de (label, value) — `value` est inséré tel quel (le
                caller décide s'il faut échapper le texte ou inclure du HTML
                pré-construit, ex: un badge `<span class="badge">...`).
        """
        return "\n".join(
            f'<div class="info-label">{label}</div>\n<div class="info-value">{value}</div>'
            for label, value in items
        )
