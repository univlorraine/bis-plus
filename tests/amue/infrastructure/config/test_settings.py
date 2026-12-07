"""
Tests unitaires pour la configuration AMUEConfig
"""
from unittest.mock import MagicMock, patch

import pytest

from amue.infrastructure.config.settings import AMUEConfig, AMUEDefaults, get_config, reload_config


class TestAMUEConfigValidation:
    """Tests pour la validation de AMUEConfig"""

    def _create_valid_config(self, **overrides):
        """Crée une configuration valide avec possibilité de surcharge"""
        defaults = {
            'universite': 'ul',
            'api_endpoint_admin': 'https://api.example.com/admin',
            'api_endpoint_table': 'https://api.example.com/table',
            'api_max_retries': 3,
            'api_retry_delay_seconds': 30,
            'polling_interval_minutes': 10,
            'polling_max_wait_hours': 6,
            'polling_exponential_backoff': False,
            'import_batch_size': 5000,
            'import_max_memory_mb': 512,
            'smtp_host': 'mailhog',
            'smtp_port': 1025,
            'smtp_from': 'airflow@amue.local',
            'report_recipients': ['admin@example.com'],
        }
        defaults.update(overrides)
        return AMUEConfig(**defaults)

    def test_valid_config(self):
        """Configuration valide ne doit pas lever d'erreur"""
        config = self._create_valid_config()
        assert config.universite == 'ul'
        assert config.api_max_retries == 3

    def test_invalid_universite_empty(self):
        """Université vide doit lever une erreur"""
        with pytest.raises(ValueError, match="universite"):
            self._create_valid_config(universite='')

    def test_invalid_universite_format(self):
        """Format d'université invalide doit lever une erreur"""
        with pytest.raises(ValueError, match="universite"):
            self._create_valid_config(universite='u')  # Trop court

        with pytest.raises(ValueError, match="universite"):
            self._create_valid_config(universite='univ@invalid')  # Caractères invalides

    def test_invalid_api_max_retries(self):
        """api_max_retries hors limites doit lever une erreur"""
        with pytest.raises(ValueError, match="api_max_retries"):
            self._create_valid_config(api_max_retries=0)

        with pytest.raises(ValueError, match="api_max_retries"):
            self._create_valid_config(api_max_retries=11)

    def test_invalid_api_retry_delay(self):
        """api_retry_delay_seconds hors limites doit lever une erreur"""
        with pytest.raises(ValueError, match="api_retry_delay_seconds"):
            self._create_valid_config(api_retry_delay_seconds=0)

        with pytest.raises(ValueError, match="api_retry_delay_seconds"):
            self._create_valid_config(api_retry_delay_seconds=301)

    def test_invalid_polling_interval(self):
        """polling_interval_minutes hors limites doit lever une erreur"""
        with pytest.raises(ValueError, match="polling_interval_minutes"):
            self._create_valid_config(polling_interval_minutes=0)

        with pytest.raises(ValueError, match="polling_interval_minutes"):
            self._create_valid_config(polling_interval_minutes=121)

    def test_invalid_polling_max_wait(self):
        """polling_max_wait_hours hors limites doit lever une erreur"""
        with pytest.raises(ValueError, match="polling_max_wait_hours"):
            self._create_valid_config(polling_max_wait_hours=0)

        with pytest.raises(ValueError, match="polling_max_wait_hours"):
            self._create_valid_config(polling_max_wait_hours=25)

    def test_invalid_batch_size(self):
        """import_batch_size hors limites doit lever une erreur"""
        with pytest.raises(ValueError, match="import_batch_size"):
            self._create_valid_config(import_batch_size=50)

        with pytest.raises(ValueError, match="import_batch_size"):
            self._create_valid_config(import_batch_size=50001)

    def test_invalid_smtp_port(self):
        """smtp_port hors limites doit lever une erreur"""
        with pytest.raises(ValueError, match="smtp_port"):
            self._create_valid_config(smtp_port=0)

        with pytest.raises(ValueError, match="smtp_port"):
            self._create_valid_config(smtp_port=65536)

    def test_invalid_smtp_from(self):
        """smtp_from invalide doit lever une erreur"""
        with pytest.raises(ValueError, match="smtp_from"):
            self._create_valid_config(smtp_from='invalid-email')

        with pytest.raises(ValueError, match="smtp_from"):
            self._create_valid_config(smtp_from='')


class TestAMUEDefaultsCalculateBatchSize:
    def test_small_table_uses_base_size(self):
        assert AMUEDefaults.calculate_batch_size(10) == AMUEDefaults.IMPORT_BATCH_SIZE

    def test_medium_table_halves_base_size(self):
        assert AMUEDefaults.calculate_batch_size(60) == max(
            AMUEDefaults.IMPORT_BATCH_SIZE_MIN, AMUEDefaults.IMPORT_BATCH_SIZE // 2
        )

    def test_large_table_quarters_base_size(self):
        assert AMUEDefaults.calculate_batch_size(150) == max(
            AMUEDefaults.IMPORT_BATCH_SIZE_MIN, AMUEDefaults.IMPORT_BATCH_SIZE // 4
        )

    def test_boundary_at_50_uses_base_size(self):
        """column_count=50 n'est pas > 50 : reste au cas 'petite table'."""
        assert AMUEDefaults.calculate_batch_size(50) == AMUEDefaults.IMPORT_BATCH_SIZE

    def test_boundary_at_100_uses_half(self):
        """column_count=100 n'est pas > 100 : reste au cas 'table moyenne'."""
        assert AMUEDefaults.calculate_batch_size(100) == max(
            AMUEDefaults.IMPORT_BATCH_SIZE_MIN, AMUEDefaults.IMPORT_BATCH_SIZE // 2
        )


class TestAMUEDefaultsGetLogPrefix:
    def test_known_component_lowercase(self):
        assert AMUEDefaults.get_log_prefix('import') == AMUEDefaults.LOG_PREFIX_IMPORT

    def test_known_component_case_insensitive(self):
        assert AMUEDefaults.get_log_prefix('BATCH') == AMUEDefaults.LOG_PREFIX_BATCH

    def test_all_known_components(self):
        for component, expected in [
            ('import', AMUEDefaults.LOG_PREFIX_IMPORT),
            ('batch', AMUEDefaults.LOG_PREFIX_BATCH),
            ('api', AMUEDefaults.LOG_PREFIX_API),
            ('bluegreen', AMUEDefaults.LOG_PREFIX_BLUEGREEN),
            ('sync', AMUEDefaults.LOG_PREFIX_SYNC),
            ('switch', AMUEDefaults.LOG_PREFIX_SWITCH),
        ]:
            assert AMUEDefaults.get_log_prefix(component) == expected

    def test_unknown_component_falls_back_to_generic_format(self):
        assert AMUEDefaults.get_log_prefix('unknown') == '[UNKNOWN]'


class TestFromAirflowVariables:
    """Tests pour AMUEConfig.from_airflow_variables (chargement + helper get_var)."""

    def _mock_varmgr_get(self, overrides=None):
        _vars = {
            'universite': 'ul',
            'api_endpoint_admin': 'https://api.example.com/admin',
            'api_endpoint_table': 'https://api.example.com/table',
            'amue_report_recipients': 'admin@example.com',
            'amue_api_source': 'cdv',
            'amue_polling_exponential_backoff': 'false',
            'smtp_host': AMUEDefaults.SMTP_HOST,
            'smtp_mail_from': AMUEDefaults.SMTP_FROM,
        }
        if overrides:
            _vars.update(overrides)

        def _get(key, default=None):
            return _vars.get(key, default)

        return _get

    @patch('amue.infrastructure.config.settings.VarMgr')
    def test_loads_config_with_all_required_variables_present(self, mock_varmgr):
        mock_varmgr.get.side_effect = self._mock_varmgr_get()
        mock_varmgr.get_int.side_effect = lambda key, default: default

        config = AMUEConfig.from_airflow_variables()

        assert config.universite == 'ul'
        assert config.api_endpoint_admin == 'https://api.example.com/admin'
        assert config.api_endpoint_table == 'https://api.example.com/table'
        assert config.report_recipients == ['admin@example.com']

    @patch('amue.infrastructure.config.settings.VarMgr')
    def test_raises_when_required_variable_returns_none(self, mock_varmgr):
        mock_varmgr.get.side_effect = self._mock_varmgr_get({'universite': None})
        mock_varmgr.get_int.side_effect = lambda key, default: default

        with pytest.raises(ValueError, match="universite"):
            AMUEConfig.from_airflow_variables()

    @patch('amue.infrastructure.config.settings.VarMgr')
    def test_raises_when_required_variable_lookup_raises(self, mock_varmgr):
        """VarMgr.get lève une exception sur une variable obligatoire -> ValueError wrappé."""
        def _get(key, default=None):
            if key == 'api_endpoint_admin':
                raise RuntimeError("connexion metastore impossible")
            return self._mock_varmgr_get()(key, default)

        mock_varmgr.get.side_effect = _get
        mock_varmgr.get_int.side_effect = lambda key, default: default

        with pytest.raises(ValueError, match="api_endpoint_admin"):
            AMUEConfig.from_airflow_variables()

    @patch('amue.infrastructure.config.settings.VarMgr')
    def test_optional_variable_lookup_failure_falls_back_to_default(self, mock_varmgr):
        """VarMgr.get lève une exception sur une variable optionnelle -> valeur par défaut, pas d'erreur."""
        def _get(key, default=None):
            if key == 'smtp_host':
                raise RuntimeError("erreur transitoire")
            return self._mock_varmgr_get()(key, default)

        mock_varmgr.get.side_effect = _get
        mock_varmgr.get_int.side_effect = lambda key, default: default

        config = AMUEConfig.from_airflow_variables()

        assert config.smtp_host == AMUEDefaults.SMTP_HOST

    @patch('amue.infrastructure.config.settings.VarMgr')
    def test_polling_exponential_backoff_parsed_from_string(self, mock_varmgr):
        mock_varmgr.get.side_effect = self._mock_varmgr_get({'amue_polling_exponential_backoff': 'true'})
        mock_varmgr.get_int.side_effect = lambda key, default: default

        config = AMUEConfig.from_airflow_variables()

        assert config.polling_exponential_backoff is True


class TestConfigSingleton:
    """Tests pour get_config/reload_config (singleton thread-safe)."""

    def setup_method(self):
        import amue.infrastructure.config.settings as settings_module
        self._settings_module = settings_module
        self._original_config = settings_module._config
        settings_module._config = None

    def teardown_method(self):
        self._settings_module._config = self._original_config

    @patch('amue.infrastructure.config.settings.AMUEConfig')
    def test_get_config_builds_once_and_caches(self, MockConfig):
        MockConfig.from_airflow_variables.return_value = MagicMock()

        first = get_config()
        second = get_config()

        assert first is second
        MockConfig.from_airflow_variables.assert_called_once()

    @patch('amue.infrastructure.config.settings.AMUEConfig')
    def test_reload_config_forces_new_instance(self, MockConfig):
        MockConfig.from_airflow_variables.side_effect = [MagicMock(), MagicMock()]

        first = get_config()
        second = reload_config()

        assert first is not second
        assert MockConfig.from_airflow_variables.call_count == 2

