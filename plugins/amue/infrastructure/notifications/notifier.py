# amue/notifications/notifier.py
"""Layer: infrastructure

Service de notification pour les DAGs AMUE."""
import logging
from typing import Any, Dict, List

from common.infrastructure.notifications.base_notifier import BaseNotificationService
from common.infrastructure.notifications.email_service import Email
from common.infrastructure.notifications.subject_template import render_subject
from amue.infrastructure.notifications.templates import NotificationTemplates
from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr

logger = logging.getLogger(__name__)


class NotificationService(BaseNotificationService):
    """Service unifié de notification par email pour les DAGs AMUE."""

    SYSTEM_NAME = 'AMUE'
    DEFAULT_DAG_ID = 'amue_multi_table_import'
    TEMPLATES_CLASS = NotificationTemplates

    def _load_recipients(self) -> List[str]:
        """Charge la liste des destinataires depuis les variables Airflow."""
        return self._load_recipients_from('amue_report_recipients')

    @staticmethod
    def _load_recipients_from(var_name: str) -> List[str]:
        """Charge et parse une liste de destinataires depuis une variable Airflow
        donnée (CSV d'emails). Utilisé pour `amue_report_recipients` (notifications
        génériques) et pour les variables dédiées des rapports spécialisés
        (ex. `amue_validate_views_recipients`)."""
        recipients_var = VarMgr.get(var_name, default=None)
        if not recipients_var:
            logger.warning(
                f"Variable Airflow '{var_name}' non configurée"
                " — la notification email ne sera pas envoyée"
            )
            return []
        recipients = [r.strip() for r in recipients_var.split(',') if r.strip()]
        logger.debug(f"Destinataires chargés depuis {var_name}: {recipients}")
        return recipients

    def _build_error_subject(self, context: Dict[str, Any]) -> str:
        """Construit le sujet de l'email d'erreur (surchargeable via la variable
        Airflow `amue_mail_subject_error`, gabarit `str.format`)."""
        date_str = self._format_date(None)
        dag_id = context.get('dag_id', 'unknown')
        fallback = f"[ERREUR] Import AMUE - {dag_id} - {date_str}"
        return render_subject(
            'amue_mail_subject_error',
            {'dag_id': dag_id, 'date': date_str},
            fallback,
        )

    def _build_success_subject(self, context: Dict[str, Any]) -> str:
        """Construit le sujet de l'email de succès (surchargeable via la variable
        Airflow `amue_mail_subject_success`, gabarit `str.format`)."""
        date_str = self._format_date(None)
        tables_count = len(context.get('tables_imported', []))
        total_rows = context.get('total_rows', 0)
        fallback = f"[SUCCÈS] Import AMUE - {tables_count} table(s) - {total_rows:,} nouvelles lignes - {date_str}"
        return render_subject(
            'amue_mail_subject_success',
            {
                'dag_id': context.get('dag_id', 'unknown'),
                'tables_count': tables_count,
                'total_rows': total_rows,
                'date': date_str,
            },
            fallback,
        )

    def notify_custom_views_validation(self, data: Dict[str, Any]) -> bool:
        """
        Envoie le rapport de validation des vues custom (DAG `amue_validate_views`).

        Destinataires dédiés : variable Airflow `amue_validate_views_recipients`
        (CSV d'emails), distincte de `amue_report_recipients` — ce rapport
        s'adresse typiquement aux personnes qui modifient les fichiers SQL de
        `scripts/sql/custom_views/`, pas forcément aux destinataires des
        rapports d'import.
        """
        recipients = self._load_recipients_from('amue_validate_views_recipients')
        if not recipients:
            logger.warning(
                f"[{self.SYSTEM_NAME}] Aucun destinataire configuré pour la validation"
                " des vues custom — notification ignorée"
            )
            return False
        logger.info(f"[{self.SYSTEM_NAME}] Envoi du rapport de validation des vues custom")

        ok = data.get('ok', 0)
        ko = data.get('ko', 0)
        target_schema = data.get('target_schema', '?')
        date_str = self._format_date(None)

        context = {
            'title': data.get('title', f"Validation vues custom {self.SYSTEM_NAME}"),
            'subtitle': self._format_date(self._resolve_execution_date(data)),
            'dag_id': data.get('dag_id', 'amue_validate_views'),
            'target_schema': target_schema,
            'ok': ok,
            'ko': ko,
            'files_processed': data.get('files_processed', []),
            'files_failed': data.get('files_failed', []),
        }
        suffix = ' — erreurs détectées' if ko > 0 else ''
        fallback_subject = (
            f"[VALIDATION] Vues custom {self.SYSTEM_NAME}"
            f" — {ok} OK, {ko} KO{suffix} — {date_str}"
        )
        subject = render_subject(
            f'{self.SYSTEM_NAME.lower()}_mail_subject_validate_views',
            {
                'system': self.SYSTEM_NAME,
                'ok': ok,
                'ko': ko,
                'suffix': suffix,
                'target_schema': target_schema,
                'date': date_str,
            },
            fallback_subject,
        )
        html_content = self.TEMPLATES_CLASS.render_custom_views_validation(context)
        email = Email(to=recipients, subject=subject, html_content=html_content)
        return self.email_service.send(email)
