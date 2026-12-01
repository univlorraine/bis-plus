# tests/amue/domain/test_entrepot_structure_fetcher.py
"""Tests unitaires pour EntrepotStructureFetcher (source 'entrepot')."""
import pytest
from unittest.mock import MagicMock

from amue.domain.entrepot_structure_fetcher import EntrepotStructureFetcher


class TestEntrepotStructureFetcherFetchStructure:
    """Tests pour EntrepotStructureFetcher.fetch_structure()."""

    def test_calls_rpc_get_file_with_def_suffix_and_plain_headers(self):
        """L'endpoint /rpc/get_file est appelé avec le header Accept: text/plain."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),CODE CHAR(4)"
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api/")

        columns = fetcher.fetch_structure("csks")

        hook.call_api.assert_called_once_with(
            "https://entrepot/api/rpc/get_file",
            params={'nom_table': 'CSKS.def'},
            extra_headers={'Accept': 'text/plain'},
        )
        assert columns == [
            {'name': 'MANDT', 'type_original': 'CHAR(3)', 'type_postgres': 'CHAR(3)'},
            {'name': 'CODE', 'type_original': 'CHAR(4)', 'type_postgres': 'CHAR(4)'},
        ]

    def test_strips_trailing_slash_from_base_endpoint(self):
        """Le slash final de base_endpoint est retiré avant de construire l'URL."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3)"
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api///")

        fetcher.fetch_structure("csks")

        called_url = hook.call_api.call_args[0][0]
        assert called_url == "https://entrepot/api/rpc/get_file"

    def test_parses_dict_response_with_definition_key(self):
        """Une réponse dict avec clé 'definition' est utilisée comme définition de colonnes."""
        hook = MagicMock()
        hook.call_api.return_value = {'definition': 'MANDT CHAR(3)'}
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        columns = fetcher.fetch_structure("csks")

        assert columns == [{'name': 'MANDT', 'type_original': 'CHAR(3)', 'type_postgres': 'CHAR(3)'}]

    def test_excludes_meta_columns(self):
        """_SOURCE et _IMPORTED_AT sont exclues de la structure."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),_SOURCE CHAR(10),_IMPORTED_AT TIMESTAMP"
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        columns = fetcher.fetch_structure("csks")

        assert [c['name'] for c in columns] == ['MANDT']

    def test_skips_malformed_column_definitions(self):
        """Une définition sans type (un seul mot) est ignorée sans lever."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),INCOMPLETE"
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        columns = fetcher.fetch_structure("csks")

        assert [c['name'] for c in columns] == ['MANDT']

    def test_skips_empty_segment_from_double_comma(self):
        """Un segment vide (double virgule) est ignoré sans lever."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT CHAR(3),,CODE CHAR(4)"
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        columns = fetcher.fetch_structure("csks")

        assert [c['name'] for c in columns] == ['MANDT', 'CODE']

    def test_raises_with_table_name_when_no_column_found(self):
        """Aucune colonne valide : ValueError mentionnant le nom de la table."""
        hook = MagicMock()
        hook.call_api.return_value = ""
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        with pytest.raises(ValueError, match="Aucune colonne trouvée pour csks"):
            fetcher.fetch_structure("csks")

    def test_coerces_non_str_non_dict_response_to_str(self):
        """Une réponse ni str ni dict (ex: liste) est convertie via str() avant parsing."""
        hook = MagicMock()
        hook.call_api.return_value = None
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        with pytest.raises(ValueError):
            fetcher.fetch_structure("csks")


class TestEntrepotStructureFetcherFetchPrimaryKeys:
    """Tests pour EntrepotStructureFetcher.fetch_primary_keys()."""

    def test_calls_rpc_get_file_with_keys_suffix(self):
        """L'endpoint /rpc/get_file est appelé avec le suffixe .keys."""
        hook = MagicMock()
        hook.call_api.return_value = "MANDT,CODE"
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        result = fetcher.fetch_primary_keys("csks")

        hook.call_api.assert_called_once_with(
            "https://entrepot/api/rpc/get_file",
            params={'nom_table': 'CSKS.keys'},
            extra_headers={'Accept': 'text/plain'},
        )
        assert result == "MANDT,CODE"

    def test_parses_list_response(self):
        """Une réponse liste est jointe en CSV, en filtrant les valeurs vides."""
        hook = MagicMock()
        hook.call_api.return_value = ["MANDT", "", "CODE"]
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        result = fetcher.fetch_primary_keys("csks")

        assert result == "MANDT,CODE"

    def test_parses_dict_response_with_keys_field(self):
        """Une réponse dict avec clé 'keys' est jointe en CSV."""
        hook = MagicMock()
        hook.call_api.return_value = {'keys': ['MANDT', 'CODE']}
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        result = fetcher.fetch_primary_keys("csks")

        assert result == "MANDT,CODE"

    def test_returns_empty_string_for_unexpected_response_type(self):
        """Un type de réponse inattendu (ex: int) renvoie '' plutôt que de lever."""
        hook = MagicMock()
        hook.call_api.return_value = 42
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        result = fetcher.fetch_primary_keys("csks")

        assert result == ''

    def test_returns_empty_string_when_api_raises(self):
        """Une exception de l'API est absorbée : retourne '' plutôt que de lever."""
        hook = MagicMock()
        hook.call_api.side_effect = Exception("timeout")
        fetcher = EntrepotStructureFetcher(hook, base_endpoint="https://entrepot/api")

        result = fetcher.fetch_primary_keys("csks")

        assert result == ''
