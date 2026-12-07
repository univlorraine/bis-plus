"""
Tests unitaires pour AMUEAPIHook
"""
import json
import pytest
import requests
from unittest.mock import MagicMock, patch
from datetime import datetime, timedelta


@pytest.fixture(autouse=True)
def _use_temp_airflow_home(tmp_path, monkeypatch):
    """Redirige AIRFLOW_HOME vers un répertoire temporaire pour éviter
    toute tentative de création de /opt/airflow/.cache/amue sur Windows."""
    monkeypatch.setenv('AIRFLOW_HOME', str(tmp_path))


def _make_hook(extra='{"token_url": "https://auth.example.com/token"}', host=None, conn_id='oauth_api'):
    mock_conn = MagicMock()
    mock_conn.login = 'client_id'
    mock_conn.password = 'client_secret'
    mock_conn.extra = extra
    mock_conn.host = host
    with patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection', return_value=mock_conn):
        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook
        hook = AMUEAPIHook(conn_id=conn_id)
    return hook


class TestTlsVerifyGuard:
    """Garde au niveau module : AMUE_CA_BUNDLE ne peut pas désactiver la vérification TLS."""

    def test_raises_on_reload_when_ca_bundle_disables_tls(self, monkeypatch):
        import importlib

        import amue.infrastructure.hooks.amue_api_hook as mod

        monkeypatch.setenv('AMUE_CA_BUNDLE', 'false')
        try:
            with pytest.raises(EnvironmentError, match="désactiver la vérification TLS"):
                importlib.reload(mod)
        finally:
            monkeypatch.delenv('AMUE_CA_BUNDLE', raising=False)
            importlib.reload(mod)  # restaure l'état du module pour les tests suivants


class TestGetCacheFile:
    def test_creates_cache_directory(self, tmp_path):
        from amue.infrastructure.hooks.amue_api_hook import _get_cache_file

        path = _get_cache_file()

        assert path.endswith('token.json')
        assert (tmp_path / '.cache' / 'amue').is_dir()


class TestTokenCache:
    def test_get_token_returns_none_when_file_missing(self):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache

        assert _TokenCache().get_token() == (None, False)

    def test_get_token_returns_none_on_corrupted_json(self, tmp_path, monkeypatch):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache, _get_cache_file

        cache_file = _get_cache_file()
        with open(cache_file, 'w') as f:
            f.write('not json')

        assert _TokenCache().get_token() == (None, False)

    def test_get_token_returns_none_when_fields_missing(self):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache, _get_cache_file

        with open(_get_cache_file(), 'w') as f:
            json.dump({'token': 'abc'}, f)  # pas d'expires_at

        assert _TokenCache().get_token() == (None, False)

    def test_get_token_detects_already_expired_entry(self):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache, _get_cache_file

        past = (datetime.now() - timedelta(hours=1)).isoformat()
        with open(_get_cache_file(), 'w') as f:
            json.dump({'token': 'old_token', 'expires_at': past}, f)

        token, is_valid = _TokenCache().get_token()

        assert token == 'old_token'
        assert is_valid is False

    def test_set_token_then_get_token_round_trip(self):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache

        cache = _TokenCache()
        cache.set_token('tok', 3600)

        token, is_valid = cache.get_token()

        assert token == 'tok'
        assert is_valid is True

    def test_invalidate_removes_cached_token(self):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache

        cache = _TokenCache()
        cache.set_token('tok', 3600)
        cache.invalidate()

        assert cache.get_token() == (None, False)

    def test_invalidate_is_noop_when_nothing_cached(self):
        from amue.infrastructure.hooks.amue_api_hook import _TokenCache

        # Ne doit pas lever
        _TokenCache().invalidate()


class TestAMUEAPIHookTokenExpiration:
    """Tests pour la gestion d'expiration du token OAuth"""

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    def test_is_token_expired_no_token(self, mock_get_conn):
        """Sans token, _is_token_expired doit retourner True"""
        mock_conn = MagicMock()
        mock_conn.extra = '{}'
        mock_get_conn.return_value = mock_conn

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook

        hook = AMUEAPIHook()
        assert hook._is_token_expired() is True

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    def test_is_token_expired_token_still_valid(self, mock_get_conn):
        """Token avec expiration future doit retourner False"""
        mock_conn = MagicMock()
        mock_conn.extra = '{}'
        mock_get_conn.return_value = mock_conn

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook, _token_cache

        # Reset le cache et ajoute un token valide
        _token_cache.invalidate()
        _token_cache.set_token('valid_token', 3600)  # 1 heure

        hook = AMUEAPIHook()

        assert hook._is_token_expired() is False

        # Cleanup
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    def test_is_token_expired_token_expired(self, mock_get_conn):
        """Token avec expiration passée doit retourner True"""
        mock_conn = MagicMock()
        mock_conn.extra = '{}'
        mock_get_conn.return_value = mock_conn

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook, _token_cache

        _token_cache.invalidate()
        _token_cache.set_token('expired_token', 3600)  # validité réelle = 3240s (×0.9)

        hook = AMUEAPIHook()

        # Simule un now() 2 heures dans le futur → token expiré
        future = datetime.now() + timedelta(hours=2)
        with patch('amue.infrastructure.hooks.amue_api_hook.datetime') as mock_dt:
            mock_dt.now.return_value = future
            # `datetime.fromisoformat` doit conserver son comportement réel
            mock_dt.fromisoformat = datetime.fromisoformat
            assert hook._is_token_expired() is True

        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_get_oauth_token_sets_expiration(self, mock_post, mock_get_conn):
        """get_oauth_token doit définir token_expires_at"""
        mock_conn = MagicMock()
        mock_conn.login = 'client_id'
        mock_conn.password = 'client_secret'
        mock_conn.extra = '{"token_url": "https://auth.example.com/token"}'
        mock_get_conn.return_value = mock_conn

        mock_response = MagicMock()
        mock_response.json.return_value = {
            'access_token': 'new_token',
            'expires_in': 3600,
            'token_type': 'Bearer'
        }
        mock_response.raise_for_status = MagicMock()
        mock_post.return_value = mock_response

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook, _token_cache

        # Reset le cache avant le test
        _token_cache.invalidate()

        hook = AMUEAPIHook()
        token = hook.get_oauth_token()

        assert token == 'new_token'
        assert hook.access_token == 'new_token'
        # Vérifie que le token est dans le cache et valide
        cached_token, is_valid = _token_cache.get_token()
        assert cached_token == 'new_token'
        assert is_valid is True

        # Cleanup
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_returns_cached_token_without_http_call(self, mock_post):
        hook = _make_hook()
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('cached_tok', 3600)

        token = hook.get_oauth_token()

        assert token == 'cached_tok'
        mock_post.assert_not_called()
        _token_cache.invalidate()

    def test_raises_value_error_when_token_url_missing(self):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook(extra='{}')

        with pytest.raises(ValueError, match='token_url manquant'):
            hook.get_oauth_token()

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_falls_back_to_default_expiry_when_expires_in_not_int(self, mock_post):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook()
        mock_response = MagicMock()
        mock_response.json.return_value = {'access_token': 'tok', 'expires_in': '3600'}
        mock_post.return_value = mock_response

        hook.get_oauth_token()

        _, is_valid = _token_cache.get_token()
        assert is_valid is True
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_http_error_is_reraised(self, mock_post):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook()
        error_response = MagicMock()
        error_response.status_code = 401
        mock_post.side_effect = requests.exceptions.HTTPError(response=error_response)

        with pytest.raises(requests.exceptions.HTTPError):
            hook.get_oauth_token()

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_http_error_without_response_handled(self, mock_post):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook()
        error = requests.exceptions.HTTPError()
        error.response = None
        mock_post.side_effect = error

        with pytest.raises(requests.exceptions.HTTPError):
            hook.get_oauth_token()

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_connection_error_is_reraised(self, mock_post):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook()
        mock_post.side_effect = requests.exceptions.ConnectionError("reset")

        with pytest.raises(requests.exceptions.ConnectionError):
            hook.get_oauth_token()

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.post')
    def test_missing_access_token_field_raises_value_error(self, mock_post):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook()
        mock_response = MagicMock()
        mock_response.json.return_value = {'token_type': 'Bearer'}  # pas d'access_token
        mock_post.return_value = mock_response

        with pytest.raises(ValueError, match='Reponse OAuth invalide'):
            hook.get_oauth_token()


class TestCallApiDispatch:
    """Tests pour call_api() — construction d'URL, headers, dispatch retry/simple."""

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_with_retry')
    def test_renews_token_when_expired(self, mock_with_retry):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        hook = _make_hook()
        hook.get_oauth_token = MagicMock(return_value='tok')
        mock_with_retry.return_value = {'ok': True}

        hook.call_api('some/endpoint')

        hook.get_oauth_token.assert_called_once()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_with_retry')
    def test_does_not_renew_token_when_valid(self, mock_with_retry):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook()
        hook.get_oauth_token = MagicMock()
        mock_with_retry.return_value = {'ok': True}

        hook.call_api('some/endpoint')

        hook.get_oauth_token.assert_not_called()
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_with_retry')
    def test_builds_url_from_api_base_url_in_extra(self, mock_with_retry):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook(extra='{"api_base_url": "https://api.amue.fr/"}')
        mock_with_retry.return_value = {}

        hook.call_api('/finances/table')

        url = mock_with_retry.call_args[0][0]
        assert url == 'https://api.amue.fr/finances/table'
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_with_retry')
    def test_falls_back_to_connection_host_then_default(self, mock_with_retry):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook(extra='{}', host='https://host.example.com')
        mock_with_retry.return_value = {}

        hook.call_api('table')

        url = mock_with_retry.call_args[0][0]
        assert url == 'https://host.example.com/table'
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_simple')
    def test_check_status_only_routes_to_simple_even_with_retry_true(self, mock_simple):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook()
        mock_simple.return_value = 200

        result = hook.call_api('table', check_status_only=True)

        assert result == 200
        mock_simple.assert_called_once()
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_simple')
    def test_use_retry_false_routes_to_simple(self, mock_simple):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook()
        mock_simple.return_value = {'ok': True}

        hook.call_api('table', use_retry=False)

        mock_simple.assert_called_once()
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_with_retry')
    def test_masks_sensitive_params_in_log_without_raising(self, mock_with_retry, caplog):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook()
        mock_with_retry.return_value = {}

        hook.call_api('table', params={'token': 'secret-value', 'nom': 'CSKS'})

        assert not any('secret-value' in r.message for r in caplog.records)
        _token_cache.invalidate()

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook._call_api_with_retry')
    def test_extra_headers_forwarded(self, mock_with_retry):
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        _token_cache.set_token('tok', 3600)
        hook = _make_hook()
        mock_with_retry.return_value = {}

        hook.call_api('table', extra_headers={'Accept': 'text/plain'})

        headers = mock_with_retry.call_args[0][1]
        assert headers['Accept'] == 'text/plain'
        _token_cache.invalidate()


class TestCallApiSimple:
    """Tests pour _call_api_simple (chemin sans retry intelligent)."""

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_check_status_only_returns_status_code(self, mock_get):
        hook = _make_hook()
        mock_get.return_value = MagicMock(status_code=200)

        result = hook._call_api_simple('http://api/x', {}, None, 60, True, 'x')

        assert result == 200

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_returns_parsed_json(self, mock_get):
        hook = _make_hook()
        response = MagicMock()
        response.json.return_value = {'a': 1}
        mock_get.return_value = response

        result = hook._call_api_simple('http://api/x', {}, None, 60, False, 'x')

        assert result == {'a': 1}

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_falls_back_to_raw_text_on_non_json_response(self, mock_get):
        hook = _make_hook()
        response = MagicMock()
        response.json.side_effect = ValueError("not json")
        response.text = 'plain text body'
        mock_get.return_value = response

        result = hook._call_api_simple('http://api/x', {}, None, 60, False, 'x')

        assert result == 'plain text body'

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_http_error_with_check_status_only_returns_status_code(self, mock_get):
        """requests.get() lui-même lève HTTPError (ex: hook de session) — pas raise_for_status(),
        jamais atteint quand check_status_only=True (retour avant dans le code réel)."""
        hook = _make_hook()
        error_response = MagicMock(status_code=503)
        mock_get.side_effect = requests.exceptions.HTTPError(response=error_response)

        result = hook._call_api_simple('http://api/x', {}, None, 60, True, 'x')

        assert result == 503

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_http_error_check_status_only_without_response_defaults_500(self, mock_get):
        hook = _make_hook()
        error = requests.exceptions.HTTPError()
        error.response = None
        mock_get.side_effect = error

        result = hook._call_api_simple('http://api/x', {}, None, 60, True, 'x')

        assert result == 500

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_non_401_http_error_reraised(self, mock_get):
        hook = _make_hook()
        error_response = MagicMock(status_code=404)
        mock_get.return_value.raise_for_status.side_effect = requests.exceptions.HTTPError(response=error_response)

        with pytest.raises(requests.exceptions.HTTPError):
            hook._call_api_simple('http://api/x', {}, None, 60, False, 'x')

    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook.call_api')
    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook.get_oauth_token')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_401_triggers_token_renewal_and_retries_call(self, mock_get, mock_get_token, mock_call_api):
        hook = _make_hook()
        error_response = MagicMock(status_code=401)
        mock_get.return_value.raise_for_status.side_effect = requests.exceptions.HTTPError(response=error_response)
        mock_call_api.return_value = {'retried': True}

        result = hook._call_api_simple('http://api/x', {}, {'p': 1}, 60, False, 'endpoint')

        mock_get_token.assert_called_once()
        mock_call_api.assert_called_once_with('endpoint', {'p': 1}, False)
        assert result == {'retried': True}


class TestCallApiWithRetry:
    """Tests pour _call_api_with_retry (retry intelligent réel, pas mocké)."""

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_success_on_first_attempt(self, mock_get):
        hook = _make_hook()
        response = MagicMock(status_code=200)
        response.json.return_value = {'a': 1}
        mock_get.return_value = response

        result = hook._call_api_with_retry('http://api/x', {}, None, 60)

        assert result == {'a': 1}

    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_falls_back_to_text_on_non_json(self, mock_get):
        hook = _make_hook()
        response = MagicMock(status_code=200)
        response.json.side_effect = ValueError("not json")
        response.text = 'raw'
        mock_get.return_value = response

        result = hook._call_api_with_retry('http://api/x', {}, None, 60)

        assert result == 'raw'

    @patch('common.application.retry_service.time.sleep')
    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook.get_oauth_token')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_401_renews_token_and_retries_successfully(self, mock_get, mock_get_token, mock_sleep):
        """401 (token simplement expiré) -> renouvellement + retry avec le nouveau token -> succès.

        L'exception levée pour forcer le retry (RuntimeError, pas HTTPError) est catégorisée
        UNKNOWN par le retry service (max_retries=3), donc bien retentée — contrairement à une
        HTTPError(401) qui serait catégorisée CLIENT_ERROR (max_retries=0, jamais retentée)."""
        hook = _make_hook()
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()

        def fake_renew():
            _token_cache.set_token('new_tok', 3600)
            return 'new_tok'

        mock_get_token.side_effect = fake_renew

        unauthorized = MagicMock(status_code=401)
        success = MagicMock(status_code=200)
        success.json.return_value = {'ok': True}
        mock_get.side_effect = [unauthorized, success]

        headers = {'Authorization': 'Bearer old'}
        result = hook._call_api_with_retry('http://api/x', headers, None, 60)

        assert result == {'ok': True}
        mock_get_token.assert_called_once()
        assert mock_get.call_count == 2
        # Le 2e appel HTTP porte bien le nouveau token dans le header
        second_call_headers = mock_get.call_args_list[1].kwargs['headers']
        assert second_call_headers['Authorization'] == 'Bearer new_tok'
        _token_cache.invalidate()

    @patch('common.application.retry_service.time.sleep')
    @patch('amue.infrastructure.hooks.amue_api_hook.AMUEAPIHook.get_oauth_token')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_persistent_401_fails_after_single_retry_without_looping(
        self, mock_get, mock_get_token, mock_sleep
    ):
        """401 toujours présent après renouvellement (credentials invalides, pas juste expirés)
        -> échec après exactement 2 appels (pas de boucle de retry supplémentaire) : la 2e
        tentative retombe sur raise_for_status() -> HTTPError(401) -> CLIENT_ERROR -> max_retries=0."""
        hook = _make_hook()
        from amue.infrastructure.hooks.amue_api_hook import _token_cache
        _token_cache.invalidate()
        mock_get_token.side_effect = lambda: _token_cache.set_token('new_tok', 3600)

        first = MagicMock(status_code=401)
        second = MagicMock(status_code=401)
        second.raise_for_status.side_effect = requests.exceptions.HTTPError(response=second)
        mock_get.side_effect = [first, second]

        with pytest.raises(requests.exceptions.HTTPError):
            hook._call_api_with_retry('http://api/x', {'Authorization': 'Bearer old'}, None, 60)

        mock_get_token.assert_called_once()  # renouvelé une seule fois
        assert mock_get.call_count == 2  # 1 appel initial + 1 retry, pas plus
        _token_cache.invalidate()

    @patch('common.application.retry_service.time.sleep')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_retries_on_server_error_then_succeeds(self, mock_get, mock_sleep):
        """Exerce on_retry() pour SERVER_ERROR (5xx) + le log de succès après >1 tentative."""
        hook = _make_hook()
        failing = MagicMock(status_code=500)
        failing.raise_for_status.side_effect = requests.exceptions.HTTPError(response=failing)
        success = MagicMock(status_code=200)
        success.json.return_value = {'ok': True}
        mock_get.side_effect = [failing, success]

        result = hook._call_api_with_retry('http://api/x', {}, None, 60)

        assert result == {'ok': True}
        assert mock_get.call_count == 2

    @patch('common.application.retry_service.time.sleep')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_retries_on_rate_limit_then_succeeds(self, mock_get, mock_sleep):
        """Exerce on_retry() pour RATE_LIMITED (429)."""
        hook = _make_hook()
        failing = MagicMock(status_code=429)
        failing.raise_for_status.side_effect = requests.exceptions.HTTPError(response=failing)
        success = MagicMock(status_code=200)
        success.json.return_value = {'ok': True}
        mock_get.side_effect = [failing, success]

        result = hook._call_api_with_retry('http://api/x', {}, None, 60)

        assert result == {'ok': True}

    @patch('common.application.retry_service.time.sleep')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_retries_on_timeout_then_succeeds(self, mock_get, mock_sleep):
        """Exerce on_retry() pour TIMEOUT."""
        hook = _make_hook()
        success = MagicMock(status_code=200)
        success.json.return_value = {'ok': True}
        mock_get.side_effect = [requests.exceptions.Timeout("slow"), success]

        result = hook._call_api_with_retry('http://api/x', {}, None, 60)

        assert result == {'ok': True}

    @patch('common.application.retry_service.time.sleep')
    @patch('amue.infrastructure.hooks.amue_api_hook.requests.get')
    def test_exhausted_retries_raises_last_error(self, mock_get, mock_sleep):
        hook = _make_hook()
        mock_get.side_effect = requests.exceptions.ConnectionError("down")

        with pytest.raises(requests.exceptions.ConnectionError):
            hook._call_api_with_retry('http://api/x', {}, None, 60)

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    def test_parse_connection_extra_valid_json(self, mock_get_conn):
        """_parse_connection_extra avec JSON valide"""
        mock_conn = MagicMock()
        mock_conn.extra = '{"token_url": "https://auth.example.com/token", "api_base_url": "https://api.example.com"}'
        mock_get_conn.return_value = mock_conn

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook

        hook = AMUEAPIHook()
        extra = hook._parse_connection_extra()

        assert extra['token_url'] == 'https://auth.example.com/token'
        assert extra['api_base_url'] == 'https://api.example.com'

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    def test_parse_connection_extra_invalid_json(self, mock_get_conn):
        """_parse_connection_extra avec JSON invalide retourne dict vide"""
        mock_conn = MagicMock()
        mock_conn.extra = 'invalid json'
        mock_get_conn.return_value = mock_conn

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook

        hook = AMUEAPIHook()
        extra = hook._parse_connection_extra()

        assert extra == {}

    @patch('amue.infrastructure.hooks.amue_api_hook.get_airflow_connection')
    def test_parse_connection_extra_empty(self, mock_get_conn):
        """_parse_connection_extra avec extra vide retourne dict vide"""
        mock_conn = MagicMock()
        mock_conn.extra = None
        mock_get_conn.return_value = mock_conn

        from amue.infrastructure.hooks.amue_api_hook import AMUEAPIHook

        hook = AMUEAPIHook()
        extra = hook._parse_connection_extra()

        assert extra == {}
