"""Tests unitaires pour EmailConfig, Email et EmailService."""
from unittest.mock import MagicMock, patch


class TestEmailConfig:
    """Tests pour EmailConfig"""

    def test_email_config_defaults(self):
        """Valeurs par defaut de EmailConfig"""
        from common.infrastructure.notifications.email_service import EmailConfig

        config = EmailConfig(
            host='mailhog',
            port=1025,
            from_email='test@example.com'
        )

        assert config.host == 'mailhog'
        assert config.port == 1025
        assert config.from_email == 'test@example.com'
        assert config.use_tls is False
        assert config.username is None
        assert config.password is None
        assert config.timeout == 30

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_email_config_from_airflow(self, mock_varmgr):
        """Charge la config depuis Airflow"""
        mock_varmgr.get.side_effect = lambda key, default=None: {
            'smtp_host': 'smtp.example.com',
            'smtp_port': '587',
            'smtp_mail_from': 'airflow@example.com',
            'smtp_use_tls': 'true',
            'smtp_username': 'user',
            'smtp_password': 'pass',
            'smtp_timeout': '60'
        }.get(key, default)
        mock_varmgr.get_int.side_effect = lambda key, default=None, min_value=None, max_value=None: int(
            mock_varmgr.get(key, default)
        )

        from common.infrastructure.notifications.email_service import EmailConfig

        config = EmailConfig.from_airflow_variables()

        assert config.host == 'smtp.example.com'
        assert config.port == 587
        assert config.from_email == 'airflow@example.com'
        assert config.use_tls is True
        assert config.username == 'user'
        assert config.password == 'pass'
        assert config.timeout == 60


class TestEmail:
    """Tests pour Email dataclass"""

    def test_email_creation(self):
        """Creation d'un email"""
        from common.infrastructure.notifications.email_service import Email

        email = Email(
            to=['user@example.com', 'admin@example.com'],
            subject='Test Subject',
            html_content='<h1>Hello</h1>'
        )

        assert email.to == ['user@example.com', 'admin@example.com']
        assert email.subject == 'Test Subject'
        assert email.html_content == '<h1>Hello</h1>'
        assert email.text_content is None

    def test_email_with_text(self):
        """Creation d'un email avec texte"""
        from common.infrastructure.notifications.email_service import Email

        email = Email(
            to=['user@example.com'],
            subject='Test',
            html_content='<h1>Hello</h1>',
            text_content='Hello'
        )

        assert email.text_content == 'Hello'


class TestEmailService:
    """Tests pour EmailService"""

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_init_default_config(self, mock_varmgr):
        """Initialisation avec config par defaut"""
        mock_varmgr.get.side_effect = lambda key, default=None: default
        mock_varmgr.get_int.side_effect = lambda key, default=None, min_value=None, max_value=None: int(
            mock_varmgr.get(key, default)
        )

        from common.infrastructure.notifications.email_service import EmailService

        service = EmailService()

        assert service.config.host == 'mailhog'
        assert service.config.port == 1025

    def test_init_custom_config(self):
        """Initialisation avec config personnalisee"""
        from common.infrastructure.notifications.email_service import EmailService, EmailConfig

        config = EmailConfig(
            host='custom.smtp.com',
            port=25,
            from_email='custom@example.com'
        )

        service = EmailService(config=config)

        assert service.config.host == 'custom.smtp.com'

    @patch('common.infrastructure.notifications.email_service.smtplib.SMTP')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_send_success(self, mock_varmgr, mock_smtp):
        """Envoi reussi"""
        mock_varmgr.get.side_effect = lambda key, default=None: default
        mock_server = MagicMock()
        mock_smtp.return_value.__enter__.return_value = mock_server

        from common.infrastructure.notifications.email_service import EmailService, Email

        service = EmailService()
        email = Email(
            to=['user@example.com'],
            subject='Test',
            html_content='<h1>Hello</h1>'
        )

        result = service.send(email)

        assert result is True
        mock_server.sendmail.assert_called_once()

    @patch('common.infrastructure.notifications.email_service.smtplib.SMTP')
    def test_send_uses_tls_and_authenticates_when_configured(self, mock_smtp):
        """use_tls=True -> starttls() ; username/password renseignés -> login()."""
        from common.infrastructure.notifications.email_service import Email, EmailConfig, EmailService

        config = EmailConfig(
            host='smtp.example.com', port=587, from_email='a@example.com',
            use_tls=True, username='user', password='pw',
        )
        mock_server = MagicMock()
        mock_smtp.return_value.__enter__.return_value = mock_server
        service = EmailService(config=config)

        service.send(Email(to=['user@example.com'], subject='T', html_content='<p>x</p>'))

        mock_server.starttls.assert_called_once()
        mock_server.login.assert_called_once_with('user', 'pw')

    @patch('common.infrastructure.notifications.email_service.smtplib.SMTP')
    def test_send_skips_login_without_credentials(self, mock_smtp):
        from common.infrastructure.notifications.email_service import Email, EmailConfig, EmailService

        config = EmailConfig(host='smtp.example.com', port=25, from_email='a@example.com')
        mock_server = MagicMock()
        mock_smtp.return_value.__enter__.return_value = mock_server
        service = EmailService(config=config)

        service.send(Email(to=['user@example.com'], subject='T', html_content='<p>x</p>'))

        mock_server.login.assert_not_called()

    @patch('common.infrastructure.notifications.email_service.smtplib.SMTP')
    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_send_failure(self, mock_varmgr, mock_smtp):
        """Envoi echoue retourne False"""
        mock_varmgr.get.side_effect = lambda key, default=None: default
        mock_smtp.side_effect = Exception("SMTP Error")

        from common.infrastructure.notifications.email_service import EmailService, Email

        service = EmailService()
        email = Email(
            to=['user@example.com'],
            subject='Test',
            html_content='<h1>Hello</h1>'
        )

        result = service.send(email)

        assert result is False

    @patch('common.infrastructure.config.airflow_helpers.AirflowVariableManager')
    def test_build_message(self, mock_varmgr):
        """Construction du message MIME"""
        mock_varmgr.get.side_effect = lambda key, default=None: default

        from common.infrastructure.notifications.email_service import EmailService, Email

        service = EmailService()
        email = Email(
            to=['user@example.com'],
            subject='Test Subject',
            html_content='<h1>Hello</h1>',
            text_content='Hello plain'
        )

        msg = service._build_message(email)

        assert msg['Subject'] == 'Test Subject'
        assert msg['To'] == 'user@example.com'
        # Le message contient 2 parties (text + html)
        assert len(msg.get_payload()) == 2
