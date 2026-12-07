# tests/amue/domain/exceptions/test_schema.py
"""Tests unitaires pour AMUEStructureChangedError."""
from amue.domain.exceptions.schema import AMUEStructureChangedError, AMUESchemaError


class TestAMUEStructureChangedError:
    def test_stores_fingerprint_attributes(self):
        error = AMUEStructureChangedError(
            "structure modifiée",
            old_fingerprint="abc123",
            new_fingerprint="def456",
            changes="colonne ajoutée",
        )

        assert error.old_fingerprint == "abc123"
        assert error.new_fingerprint == "def456"
        assert error.changes == "colonne ajoutée"
        assert error.message == "structure modifiée"
        assert isinstance(error, AMUESchemaError)

    def test_populates_context_dict(self):
        error = AMUEStructureChangedError(
            "structure modifiée",
            old_fingerprint="abc123",
            new_fingerprint="def456",
            changes="colonne ajoutée",
        )

        assert error.context['old_fingerprint'] == "abc123"
        assert error.context['new_fingerprint'] == "def456"
        assert error.context['changes'] == "colonne ajoutée"

    def test_defaults_to_none_when_not_provided(self):
        error = AMUEStructureChangedError("structure modifiée")

        assert error.old_fingerprint is None
        assert error.new_fingerprint is None
        assert error.changes is None
