# common/notifications/subject_template.py
"""Layer: infrastructure

Rendu paramétrable des sujets d'email de notification.

Permet à un site de surcharger le sujet d'une notification via une variable
Airflow (gabarit `str.format`, ex. "[SUCCÈS] {system} - {n} table(s) - {date}"),
sans toucher au code. En cas de gabarit invalide (placeholder inconnu, erreur
de frappe côté UI), on retombe sur le sujet par défaut plutôt que de faire
échouer l'envoi de la notification.
"""
import logging
from typing import Any, Dict

logger = logging.getLogger(__name__)


def render_subject(variable_name: str, context: Dict[str, Any], fallback: str) -> str:
    """
    Construit un sujet d'email à partir d'une variable Airflow optionnelle.

    Args:
        variable_name: nom de la variable Airflow contenant le gabarit
            (ex. "amue_mail_subject_success"). Syntaxe `str.format`.
        context: valeurs disponibles pour le gabarit (clés du contexte de
            notification, ex. "dag_id", "date", "system", "n", "total_rows", ...).
        fallback: sujet par défaut, utilisé si la variable n'est pas définie
            ou si le gabarit est invalide.

    Returns:
        Le sujet rendu, ou `fallback` si la variable est absente ou invalide.
    """
    # Import local pour rester patchable au même point que les autres accès
    # VarMgr du module (ex. EmailConfig.from_airflow_variables) et éviter les
    # imports circulaires.
    from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr

    template = VarMgr.get(variable_name, default=None)
    if not template:
        return fallback

    try:
        return template.format(**context)
    except (KeyError, IndexError, ValueError) as e:
        logger.warning(
            f"Gabarit de sujet invalide pour la variable '{variable_name}' ({e})"
            " — utilisation du sujet par défaut"
        )
        return fallback
