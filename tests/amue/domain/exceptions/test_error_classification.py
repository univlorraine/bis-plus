# tests/amue/domain/exceptions/test_error_classification.py
"""Tests unitaires pour is_retryable_error et get_error_category."""
from amue.domain.exceptions.api import AMUEAPIError, AMUEAuthError, AMUENetworkError
from amue.domain.exceptions.base import AMUEError
from amue.domain.exceptions.bluegreen import AMUEBlueGreenError, ConcurrentImportError
from amue.domain.exceptions.error_classification import (
    get_error_category,
    is_retryable_error,
)
from amue.domain.exceptions.import_ import AMUEBatchError, AMUEDatabaseError, AMUEImportError
from amue.domain.exceptions.schema import AMUESchemaError


class TestIsRetryableError:
    def test_network_error_is_retryable(self):
        assert is_retryable_error(AMUENetworkError("timeout")) is True

    def test_api_error_with_retryable_status_code_is_retryable(self):
        for status_code in (429, 500, 502, 503, 504):
            assert is_retryable_error(AMUEAPIError("erreur", status_code=status_code)) is True

    def test_api_error_with_non_retryable_status_code_is_not_retryable(self):
        assert is_retryable_error(AMUEAPIError("erreur", status_code=400)) is False

    def test_api_error_without_status_code_is_not_retryable(self):
        assert is_retryable_error(AMUEAPIError("erreur")) is False

    def test_database_connection_error_is_retryable(self):
        error = AMUEDatabaseError("connexion perdue", is_connection_error=True)
        assert is_retryable_error(error) is True

    def test_database_non_connection_error_is_not_retryable(self):
        error = AMUEDatabaseError("contrainte violée", is_connection_error=False)
        assert is_retryable_error(error) is False

    def test_concurrent_import_error_is_retryable(self):
        assert is_retryable_error(ConcurrentImportError("import en cours")) is True

    def test_generic_amue_error_is_not_retryable(self):
        assert is_retryable_error(AMUEError("erreur générique")) is False

    def test_timeout_error_is_retryable(self):
        assert is_retryable_error(TimeoutError("délai dépassé")) is True

    def test_connection_error_is_retryable(self):
        assert is_retryable_error(ConnectionError("connexion refusée")) is True

    def test_connection_reset_error_is_retryable(self):
        assert is_retryable_error(ConnectionResetError("connexion réinitialisée")) is True

    def test_unrelated_exception_is_not_retryable(self):
        assert is_retryable_error(ValueError("valeur invalide")) is False


class TestGetErrorCategory:
    def test_auth_error_category(self):
        assert get_error_category(AMUEAuthError("token invalide")) == 'auth'

    def test_network_error_category(self):
        assert get_error_category(AMUENetworkError("timeout")) == 'network'

    def test_api_error_category(self):
        assert get_error_category(AMUEAPIError("erreur API")) == 'api'

    def test_database_error_category(self):
        assert get_error_category(AMUEDatabaseError("erreur DB")) == 'database'

    def test_batch_error_category(self):
        assert get_error_category(AMUEBatchError("erreur batch")) == 'batch'

    def test_import_error_category(self):
        assert get_error_category(AMUEImportError("erreur import")) == 'import'

    def test_schema_error_category(self):
        assert get_error_category(AMUESchemaError("erreur schéma")) == 'schema'

    def test_bluegreen_error_category(self):
        assert get_error_category(AMUEBlueGreenError("erreur bluegreen")) == 'bluegreen'

    def test_generic_amue_error_category(self):
        assert get_error_category(AMUEError("erreur générique")) == 'amue'

    def test_unknown_error_category(self):
        assert get_error_category(ValueError("non lié à AMUE")) == 'unknown'

    def test_auth_error_takes_precedence_over_api_and_network(self):
        """AMUEAuthError hérite de AMUEAPIError (via AMUEAPIError) : l'ordre des
        isinstance doit bien retourner 'auth', pas 'api' ou 'network'."""
        error = AMUEAuthError("session expirée")
        assert isinstance(error, AMUEAPIError)
        assert get_error_category(error) == 'auth'
