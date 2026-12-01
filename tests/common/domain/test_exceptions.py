# tests/common/domain/test_exceptions.py
"""Tests unitaires pour la hiérarchie d'exceptions partagée AMUE/ECC."""
from common.domain.exceptions import (
    BaseError,
    BatchError,
    BlueGreenError,
    ConcurrentImportError,
    DatabaseError,
    DataError,
    ImportError_,
    SchemaError,
    ViewSwitchError,
)


class TestBaseError:
    def test_str_without_correlation_id_is_plain_message(self):
        assert str(BaseError("boom")) == "boom"

    def test_str_with_correlation_id_is_prefixed(self):
        assert str(BaseError("boom", correlation_id="run-42")) == "[run-42] boom"

    def test_to_dict_contains_expected_keys(self):
        error = BaseError("boom", correlation_id="run-42", context={'x': 1})

        result = error.to_dict()

        assert result['error_type'] == 'BaseError'
        assert result['message'] == 'boom'
        assert result['correlation_id'] == 'run-42'
        assert result['context'] == {'x': 1}
        assert 'timestamp' in result

    def test_context_defaults_to_empty_dict(self):
        assert BaseError("boom").context == {}


class TestSubclassesPopulateContext:
    def test_import_error_context(self):
        error = ImportError_("boom", table_name='CSKS', rows_imported=5)
        assert error.context == {'table_name': 'CSKS', 'rows_imported': 5}

    def test_batch_error_context(self):
        error = BatchError("boom", batch_num=2, batch_size=100)
        assert error.context['batch_num'] == 2
        assert error.context['batch_size'] == 100

    def test_data_error_context(self):
        error = DataError("boom", column_name='c_fonds', invalid_value='abc')
        assert error.context['column_name'] == 'c_fonds'
        assert error.context['invalid_value'] == 'abc'

    def test_database_error_context(self):
        error = DatabaseError("boom", sql_state='08001', is_connection_error=True)
        assert error.context['sql_state'] == '08001'
        assert error.context['is_connection_error'] is True

    def test_schema_error_context(self):
        error = SchemaError("boom", table_name='t', schema_name='s')
        assert error.context == {'table_name': 't', 'schema_name': 's'}

    def test_bluegreen_error_context(self):
        error = BlueGreenError("boom", active_schema='splus_blue', target_schema='splus_green')
        assert error.context['active_schema'] == 'splus_blue'

    def test_concurrent_import_error_default_message(self):
        error = ConcurrentImportError()
        assert "déjà en cours" in str(error)

    def test_view_switch_error_context(self):
        error = ViewSwitchError("boom", failed_view='v_csks')
        assert error.context['failed_view'] == 'v_csks'
