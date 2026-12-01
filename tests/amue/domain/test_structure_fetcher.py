# tests/amue/domain/test_structure_fetcher.py
"""Tests unitaires pour split_column_defs et APIStructureFetcher (source 'cdv')."""
import pytest
from unittest.mock import MagicMock

from amue.domain.structure_fetcher import APIStructureFetcher, split_column_defs


class TestSplitColumnDefs:
    """Tests pour split_column_defs()."""

    def test_splits_simple_columns(self):
        """Des colonnes sans parenthèses sont découpées sur la virgule."""
        assert split_column_defs("MANDT CHAR,CODE CHAR") == ["MANDT CHAR", "CODE CHAR"]

    def test_does_not_split_inside_parentheses(self):
        """Un split naïf casserait NUMERIC(15,2) ; la virgule interne est préservée."""
        result = split_column_defs("MANDT CHAR(3),WKGBTR NUMERIC(15,2),CODE CHAR(4)")

        assert result == ["MANDT CHAR(3)", "WKGBTR NUMERIC(15,2)", "CODE CHAR(4)"]

    def test_empty_string_returns_empty_list(self):
        """Une chaîne vide ne produit aucune partie."""
        assert split_column_defs("") == []

    def test_single_column_without_comma(self):
        """Une seule colonne (pas de virgule) est retournée telle quelle."""
        assert split_column_defs("MANDT CHAR(3)") == ["MANDT CHAR(3)"]


class TestAPIStructureFetcherFetchStructure:
    """Tests pour APIStructureFetcher.fetch_structure()."""

    def test_parses_string_response(self):
        """Une réponse texte brut est découpée et mappée en colonnes PostgreSQL."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),CODE CHAR(4)"
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        columns = fetcher.fetch_structure("csks")

        hook.call_api.assert_called_once_with("https://api/csks", {'get': 'CSKS.def', 'f': 'json'})
        assert columns == [
            {'name': 'MANDT', 'type_original': 'CHAR(3)', 'type_postgres': 'CHAR(3)'},
            {'name': 'CODE', 'type_original': 'CHAR(4)', 'type_postgres': 'CHAR(4)'},
        ]

    def test_parses_dict_response_with_definition_key(self):
        """Une réponse dict avec clé 'definition' est utilisée comme définition de colonnes."""
        hook = MagicMock()
        hook.call_api.return_value = {'definition': 'MANDT CHAR(3)'}
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        columns = fetcher.fetch_structure("csks")

        assert columns == [{'name': 'MANDT', 'type_original': 'CHAR(3)', 'type_postgres': 'CHAR(3)'}]

    def test_excludes_meta_columns(self):
        """_SOURCE et _IMPORTED_AT sont exclues de la structure (colonnes meta internes)."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),_SOURCE CHAR(10),_IMPORTED_AT TIMESTAMP"
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        columns = fetcher.fetch_structure("csks")

        assert [c['name'] for c in columns] == ['MANDT']

    def test_skips_malformed_column_definitions(self):
        """Une définition sans type (un seul mot) est ignorée sans lever."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),INCOMPLETE"
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        columns = fetcher.fetch_structure("csks")

        assert [c['name'] for c in columns] == ['MANDT']

    def test_coerces_non_str_non_dict_response_to_str(self):
        """Une réponse ni str ni dict (ex: liste) est convertie via str() avant parsing."""
        hook = MagicMock()
        hook.call_api.return_value = None
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        with pytest.raises(ValueError):
            fetcher.fetch_structure("csks")

    def test_skips_empty_segment_from_double_comma(self):
        """Un segment vide (double virgule) est ignoré sans lever."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),,CODE CHAR(4)"
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        columns = fetcher.fetch_structure("csks")

        assert [c['name'] for c in columns] == ['MANDT', 'CODE']

    def test_raises_when_no_column_found(self):
        """Aucune colonne valide trouvée : lève ValueError plutôt que de renvoyer une liste vide."""
        hook = MagicMock()
        hook.call_api.return_value = ""
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        with pytest.raises(ValueError, match="Aucune colonne trouvée"):
            fetcher.fetch_structure("csks")


class TestAPIStructureFetcherFetchPrimaryKeys:
    """Tests pour APIStructureFetcher.fetch_primary_keys()."""

    def test_parses_string_response(self):
        """Une réponse texte brut est retournée après strip()."""
        hook = MagicMock()
        hook.call_api.return_value = "  MANDT,CODE  "
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        result = fetcher.fetch_primary_keys("csks")

        assert result == "MANDT,CODE"

    def test_parses_list_response(self):
        """Une réponse liste est jointe en CSV, en filtrant les valeurs vides."""
        hook = MagicMock()
        hook.call_api.return_value = ["MANDT", "", "CODE"]
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        result = fetcher.fetch_primary_keys("csks")

        assert result == "MANDT,CODE"

    def test_parses_dict_response_with_keys_field(self):
        """Une réponse dict avec clé 'keys' est jointe en CSV."""
        hook = MagicMock()
        hook.call_api.return_value = {'keys': ['MANDT', 'CODE']}
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        result = fetcher.fetch_primary_keys("csks")

        assert result == "MANDT,CODE"

    def test_returns_empty_string_for_unexpected_response_type(self):
        """Un type de réponse inattendu (ex: int) renvoie '' plutôt que de lever."""
        hook = MagicMock()
        hook.call_api.return_value = 42
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        result = fetcher.fetch_primary_keys("csks")

        assert result == ''

    def test_returns_empty_string_when_api_raises(self):
        """Une exception de l'API est absorbée : retourne '' plutôt que de lever."""
        hook = MagicMock()
        hook.call_api.side_effect = Exception("timeout")
        fetcher = APIStructureFetcher(hook, endpoint="https://api/csks")

        result = fetcher.fetch_primary_keys("csks")

        assert result == ''
