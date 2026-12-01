# tests/common/domain/test_validators.py
"""Tests unitaires pour la validation d'identifiants SQL."""
import pytest

from common.domain.validators import validate_column_name, validate_identifier, validate_table_name


class TestValidateTableName:
    def test_valid_name_uppercased(self):
        assert validate_table_name('csks') == 'CSKS'

    def test_strips_whitespace(self):
        assert validate_table_name('  csks  ') == 'CSKS'

    def test_empty_raises(self):
        with pytest.raises(ValueError, match="ne peut pas être vide"):
            validate_table_name('')

    def test_invalid_characters_raise(self):
        with pytest.raises(ValueError, match="invalide"):
            validate_table_name("csks; DROP TABLE x")

    def test_too_long_raises(self):
        with pytest.raises(ValueError, match="invalide"):
            validate_table_name('a' * 64)


class TestValidateColumnName:
    def test_valid_name_lowercased(self):
        assert validate_column_name('C_FONDS') == 'c_fonds'

    def test_empty_raises(self):
        with pytest.raises(ValueError, match="ne peut pas être vide"):
            validate_column_name('')

    def test_invalid_characters_raise(self):
        with pytest.raises(ValueError, match="invalide"):
            validate_column_name("c_fonds--")


class TestValidateIdentifier:
    def test_valid_identifier_unchanged_case(self):
        assert validate_identifier('MixedCase_1') == 'MixedCase_1'

    def test_empty_raises_with_identifier_type_in_message(self):
        with pytest.raises(ValueError, match="Le schéma ne peut pas être vide"):
            validate_identifier('', identifier_type='schéma')

    def test_default_identifier_type_in_message(self):
        with pytest.raises(ValueError, match="Le identifier ne peut pas être vide"):
            validate_identifier('')

    def test_invalid_characters_raise_with_capitalized_type(self):
        with pytest.raises(ValueError, match="Schéma invalide"):
            validate_identifier("bad;schema", identifier_type='schéma')

    def test_strips_whitespace(self):
        assert validate_identifier('  abc  ') == 'abc'
