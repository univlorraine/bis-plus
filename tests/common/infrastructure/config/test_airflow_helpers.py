# tests/utils/config/test_airflow_helpers.py
"""
Tests unitaires pour AirflowVariableManager.

Teste les vrais chemins du code : SDK d'abord, fallback models, default.
"""
import json
import pytest
from unittest.mock import patch, MagicMock

from common.infrastructure.config.airflow_helpers import AirflowVariableManager, get_airflow_connection


class TestAirflowVariableManagerGet:
    """Tests pour AirflowVariableManager.get - vrais chemins de code."""

    def test_get_via_sdk_success(self):
        """get() utilise SDK Variable quand disponible.

        Le default passe au SDK est un sentinel interne (pas le default appelant) : voir
        test_get_falls_through_to_models_when_sdk_cannot_resolve_outside_task_context pour
        le pourquoi. On vérifie juste que l'appel se fait sur la bonne clé.
        """
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = "sdk_value"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get("test_key")

        assert result == "sdk_value"
        args, kwargs = mock_sdk_module.Variable.get.call_args
        assert args == ("test_key",)
        assert "default" in kwargs

    def test_get_returns_caller_default_when_sdk_and_models_unavailable(self):
        """get() renvoie le default appelant quand ni SDK ni models ne sont disponibles."""
        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            result = AirflowVariableManager.get("missing", default="fallback")

        assert result == "fallback"

    def test_get_falls_through_to_models_when_sdk_cannot_resolve_outside_task_context(self):
        """Régression : airflow.sdk.Variable.get() ne lève PAS d'exception quand il ne peut
        pas résoudre la variable en dehors d'un contexte d'exécution de tâche (ex: script
        manuel `python -c`, comme ceux utilisés par manage.sh) — il renvoie silencieusement
        le default qu'on lui donne, même si la variable existe réellement (constaté en test
        réel : Variable.get('universite', default='X') renvoyait 'X' alors que la variable
        existe). get() doit alors retomber sur airflow.models, qui résout correctement la
        valeur car il interroge directement la base de métadonnées sans dépendre d'un
        contexte d'exécution.
        """
        mock_sdk_module = MagicMock()
        # Simule le comportement réel hors contexte de tâche : le SDK renvoie le default
        # tel quel (ici le sentinel interne), sans lever, même si 'key' existe réellement.
        mock_sdk_module.Variable.get.side_effect = lambda key, default: default

        mock_models_module = MagicMock()
        mock_models_module.Variable.get.return_value = "real_value"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.get("key", default="unused_default")

        assert result == "real_value"
        mock_models_module.Variable.get.assert_called_once_with("key", default_var="unused_default")

    def test_get_fallback_to_models_on_import_error(self):
        """get() fallback vers models si SDK ImportError."""
        mock_models_module = MagicMock()
        mock_models_module.Variable.get.return_value = "models_value"

        with patch.dict('sys.modules', {'airflow.sdk': None}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.get("test_key")

        assert result == "models_value"
        mock_models_module.Variable.get.assert_called_once_with("test_key", default_var=None)

    def test_get_fallback_to_models_on_key_error(self):
        """get() fallback vers models si SDK lève KeyError."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.side_effect = KeyError("not found")
        mock_models_module = MagicMock()
        mock_models_module.Variable.get.return_value = "models_value"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.get("test_key")

        assert result == "models_value"

    def test_get_returns_default_when_both_fail(self):
        """get() retourne default si SDK et models échouent."""
        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            result = AirflowVariableManager.get("missing", default="my_default")

        assert result == "my_default"

    def test_get_returns_none_default(self):
        """get() retourne None par défaut si rien ne fonctionne."""
        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            result = AirflowVariableManager.get("missing")

        assert result is None

    def test_get_models_uses_default_var_parameter(self):
        """get() utilise default_var= pour le fallback models (Airflow 2.x)."""
        mock_models_module = MagicMock()
        mock_models_module.Variable.get.return_value = "val"

        with patch.dict('sys.modules', {'airflow.sdk': None}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                AirflowVariableManager.get("key", default="def")

        mock_models_module.Variable.get.assert_called_once_with("key", default_var="def")


class TestAirflowVariableManagerGetInt:
    """Tests pour AirflowVariableManager.get_int."""

    def test_returns_default_when_missing(self):
        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            result = AirflowVariableManager.get_int("missing", default=42)

        assert result == 42

    def test_parses_string_value(self):
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = "10"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_int("key", default=1)

        assert result == 10

    def test_raises_on_non_integer_value(self):
        from airflow.exceptions import AirflowException

        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = "not_a_number"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with pytest.raises(AirflowException, match="n'est pas un entier"):
                AirflowVariableManager.get_int("key", default=1)

    def test_raises_when_below_min_value(self):
        from airflow.exceptions import AirflowException

        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = "0"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with pytest.raises(AirflowException, match=">= 1"):
                AirflowVariableManager.get_int("key", default=1, min_value=1)

    def test_raises_when_above_max_value(self):
        from airflow.exceptions import AirflowException

        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = "100000"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with pytest.raises(AirflowException, match="<= 65535"):
                AirflowVariableManager.get_int("key", default=1, max_value=65535)

    def test_accepts_value_within_bounds(self):
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = "25"

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_int("key", default=1, min_value=1, max_value=65535)

        assert result == 25


class TestAirflowVariableManagerSet:
    """Tests pour AirflowVariableManager.set - vrais chemins de code."""

    def test_set_string_via_sdk(self):
        """set() string via SDK."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()
        mock_sdk_module.Variable.set.return_value = None

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.set("key", "value")

        assert result is True
        mock_sdk_module.Variable.set.assert_called_once_with("key", "value", None)

    def test_set_dict_serializes_to_json(self):
        """set() sérialise un dict en JSON avant stockage."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()

        test_dict = {"nested": {"a": 1}, "list": [1, 2]}

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.set("key", test_dict)

        assert result is True
        # Vérifie que la valeur passée est bien du JSON
        actual_value = mock_sdk_module.Variable.set.call_args[0][1]
        parsed = json.loads(actual_value)
        assert parsed == test_dict

    def test_set_list_serializes_to_json(self):
        """set() sérialise une liste en JSON."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()

        test_list = [1, "two", {"three": 3}]

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            AirflowVariableManager.set("key", test_list)

        actual_value = mock_sdk_module.Variable.set.call_args[0][1]
        assert json.loads(actual_value) == test_list

    def test_set_fallback_to_models_when_sdk_has_no_set(self):
        """set() fallback vers models si SDK Variable n'a pas set()."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable = MagicMock(spec=[])  # Pas de méthode set

        mock_models_module = MagicMock()
        mock_models_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.set("key", "value")

        assert result is True
        mock_models_module.Variable.set.assert_called_once_with("key", "value", description=None)

    def test_set_fallback_to_models_on_sdk_import_error(self):
        """set() fallback vers models si SDK non disponible."""
        mock_models_module = MagicMock()
        mock_models_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': None}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.set("key", "value")

        assert result is True

    def test_set_returns_false_when_both_fail(self):
        """set() retourne False si SDK et models échouent."""
        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            result = AirflowVariableManager.set("key", "value")

        assert result is False

    def test_set_with_description(self):
        """set() passe la description au SDK."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            AirflowVariableManager.set("key", "value", description="My var")

        mock_sdk_module.Variable.set.assert_called_once_with("key", "value", "My var")

    def test_set_sdk_exception_falls_through_to_models(self):
        """set() fallback models si SDK lève une exception."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock(side_effect=RuntimeError("SDK error"))

        mock_models_module = MagicMock()
        mock_models_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.set("key", "value")

        assert result is True
        mock_models_module.Variable.set.assert_called_once()

    def test_set_returns_false_when_models_raises_generic_exception(self):
        """set() retourne False si Variable.set() (fallback models) lève une erreur non-ImportError."""
        with patch.dict('sys.modules', {'airflow.sdk': None}):
            mock_models_module = MagicMock()
            mock_models_module.Variable.set = MagicMock(side_effect=RuntimeError("DB down"))
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = AirflowVariableManager.set("key", "value")

        assert result is False

    def test_set_int_serializes_to_json(self):
        """set() sérialise un int en JSON."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            AirflowVariableManager.set("key", 42)

        actual_value = mock_sdk_module.Variable.set.call_args[0][1]
        assert actual_value == "42"


class TestAirflowVariableManagerGetOrRefreshJson:
    """Tests pour AirflowVariableManager.get_or_refresh_json."""

    def test_returns_fetch_result_and_caches_it(self):
        """En cas de succès, retourne fetch_fn() et le met en cache."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_or_refresh_json(
                "my_cache", lambda: ["A", "B"]
            )

        assert result == ["A", "B"]
        actual_value = mock_sdk_module.Variable.set.call_args[0][1]
        assert json.loads(actual_value) == ["A", "B"]

    def test_falls_back_to_cache_on_fetch_exception(self):
        """Si fetch_fn() lève, retombe sur le contenu déjà en cache."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get.return_value = json.dumps(["CACHED"])

        def _failing_fetch():
            raise RuntimeError("DB indisponible")

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_or_refresh_json("my_cache", _failing_fetch)

        assert result == ["CACHED"]

    def test_falls_back_to_empty_list_when_cache_never_set(self):
        """Si fetch_fn() lève et qu'aucun cache n'existe encore, retourne []."""
        def _failing_fetch():
            raise RuntimeError("API indisponible")

        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            result = AirflowVariableManager.get_or_refresh_json("my_cache", _failing_fetch)

        assert result == []

    def test_uses_custom_log_label(self):
        """log_label personnalisé n'affecte pas le comportement, juste les logs."""
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.set = MagicMock()

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_or_refresh_json(
                "my_cache", lambda: ["X"], log_label="[CUSTOM]"
            )

        assert result == ["X"]

    def test_falls_back_to_empty_list_when_cached_value_is_not_valid_json(self):
        """Cache corrompu (pas du JSON valide) : repli silencieux sur []."""
        def _failing_fetch():
            raise RuntimeError("API indisponible")

        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get = MagicMock(return_value='not valid json')

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_or_refresh_json("my_cache", _failing_fetch)

        assert result == []


class TestAirflowVariableManagerGetRequired:
    """Tests pour AirflowVariableManager.get_required."""

    def test_returns_value_when_present(self):
        mock_sdk_module = MagicMock()
        mock_sdk_module.Variable.get = MagicMock(return_value='ul')

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = AirflowVariableManager.get_required('universite')

        assert result == 'ul'

    def test_raises_default_message_when_missing(self):
        from airflow.exceptions import AirflowException

        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            with pytest.raises(AirflowException, match="La variable 'universite' doit être définie"):
                AirflowVariableManager.get_required('universite')

    def test_raises_custom_message_when_provided(self):
        from airflow.exceptions import AirflowException

        with patch.dict('sys.modules', {'airflow.sdk': None, 'airflow.models': None}):
            with pytest.raises(AirflowException, match="message personnalisé"):
                AirflowVariableManager.get_required('universite', error_msg="message personnalisé")


class TestGetAirflowConnection:
    """Tests pour get_airflow_connection (compat SDK/models)."""

    def test_uses_sdk_connection_when_available(self):
        mock_sdk_module = MagicMock()
        mock_conn = MagicMock()
        mock_sdk_module.Connection.get_connection_from_secrets.return_value = mock_conn

        with patch.dict('sys.modules', {'airflow.sdk': mock_sdk_module}):
            result = get_airflow_connection('oauth_api')

        assert result is mock_conn
        mock_sdk_module.Connection.get_connection_from_secrets.assert_called_once_with('oauth_api')

    def test_falls_back_to_models_connection_when_sdk_unavailable(self):
        mock_models_module = MagicMock()
        mock_conn = MagicMock()
        mock_models_module.Connection.get_connection_from_secrets.return_value = mock_conn

        with patch.dict('sys.modules', {'airflow.sdk': None}):
            with patch.dict('sys.modules', {'airflow.models': mock_models_module}):
                result = get_airflow_connection('oauth_api')

        assert result is mock_conn
