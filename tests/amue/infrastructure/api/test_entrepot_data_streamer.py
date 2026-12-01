"""
Tests unitaires pour EntrepotDataStreamer.
"""
import pytest
from unittest.mock import MagicMock, patch

from airflow.exceptions import AirflowException

from amue.infrastructure.api.entrepot_data_streamer import EntrepotDataStreamer


class TestEntrepotDataStreamerInit:
    """Tests d'initialisation du streamer."""

    def test_stores_hook_and_strips_trailing_slash(self):
        streamer = EntrepotDataStreamer(MagicMock(), "https://entrepot/api///")

        assert streamer.base_endpoint == "https://entrepot/api"


class TestBuildOrder:
    """Tests pour _build_order (static)."""

    def test_builds_order_from_primary_key(self):
        result = EntrepotDataStreamer._build_order({'primary_key': 'MANDT, CODE'})

        assert result == 'mandt,code'

    def test_falls_back_to_ctid_when_no_primary_key(self):
        assert EntrepotDataStreamer._build_order({}) == 'ctid'

    def test_falls_back_to_ctid_when_primary_key_empty(self):
        assert EntrepotDataStreamer._build_order({'primary_key': ''}) == 'ctid'


class TestFormatDate:
    """Tests pour _format_date (static)."""

    def test_iso_format_with_time(self):
        assert EntrepotDataStreamer._format_date("2026-01-15T10:30:00") == "20260115"

    def test_iso_format_with_z_suffix(self):
        assert EntrepotDataStreamer._format_date("2026-01-15T10:30:00Z") == "20260115"

    def test_invalid_format_fallback(self):
        assert EntrepotDataStreamer._format_date("2026/01/15") == "2026/01/"


class TestGetPageSize:
    """Tests pour _get_page_size."""

    def test_uses_top_from_info_pagination(self):
        hook = MagicMock()
        hook.call_api.return_value = {'top': 250}
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")

        result = streamer._get_page_size("csks", '', None)

        hook.call_api.assert_called_once_with(
            "https://entrepot/api/rpc/info_pagination", {'nom_table': 'CSKS'}
        )
        assert result == 250

    def test_includes_delta_filter_in_pagination_params(self):
        hook = MagicMock()
        hook.call_api.return_value = {'top': 100}
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")

        streamer._get_page_size("csks", 'AEDAT', '20260101')

        call_params = hook.call_api.call_args[0][1]
        assert call_params['w'] == "AEDAT>= '20260101'"

    @patch('amue.infrastructure.api.entrepot_data_streamer.VarMgr')
    def test_falls_back_to_variable_when_top_missing(self, mock_varmgr):
        mock_varmgr.get_int.return_value = 5000
        hook = MagicMock()
        hook.call_api.return_value = {'unexpected': 'shape'}
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")

        result = streamer._get_page_size("csks", '', None)

        mock_varmgr.get_int.assert_called_once_with('amue_import_batch_size', default=5000, min_value=1)
        assert result == 5000

    @patch('amue.infrastructure.api.entrepot_data_streamer.VarMgr')
    def test_falls_back_to_variable_when_response_not_dict(self, mock_varmgr):
        mock_varmgr.get_int.return_value = 5000
        hook = MagicMock()
        hook.call_api.return_value = "not a dict"
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")

        result = streamer._get_page_size("csks", '', None)

        assert result == 5000

    @patch('amue.infrastructure.api.entrepot_data_streamer.VarMgr')
    def test_falls_back_to_variable_when_info_pagination_raises(self, mock_varmgr):
        mock_varmgr.get_int.return_value = 5000
        hook = MagicMock()
        hook.call_api.side_effect = Exception("timeout")
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")

        result = streamer._get_page_size("csks", '', None)

        assert result == 5000


class TestStreamData:
    """Tests pour stream_data."""

    def test_single_page_yields_all_rows(self):
        hook = MagicMock()
        hook.call_api.return_value = [{"id": 1}, {"id": 2}]
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        result = list(streamer.stream_data("csks", {"import_type": "full"}))

        assert result == [{"id": 1}, {"id": 2}]

    def test_empty_first_page_stops_immediately(self):
        hook = MagicMock()
        hook.call_api.return_value = []
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        result = list(streamer.stream_data("csks", {"import_type": "full"}))

        assert result == []
        hook.call_api.assert_called_once()

    def test_paginates_until_partial_page(self):
        """Une page complète (== top) déclenche une page suivante ; une page partielle arrête."""
        hook = MagicMock()
        full_page = [{"id": i} for i in range(3)]
        partial_page = [{"id": 99}]
        hook.call_api.side_effect = [full_page, partial_page]
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=3)

        result = list(streamer.stream_data("csks", {"import_type": "full"}))

        assert len(result) == 4
        assert hook.call_api.call_count == 2
        second_call_params = hook.call_api.call_args_list[1][0][1]
        assert second_call_params['offset'] == 3

    def test_applies_delta_filter_when_configured(self):
        hook = MagicMock()
        hook.call_api.return_value = []
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        list(streamer.stream_data("csks", {
            "import_type": "delta", "delta": "AEDAT", "last_import": "2026-01-15T00:00:00",
        }))

        call_params = hook.call_api.call_args[0][1]
        assert call_params['aedat'] == 'gte.20260115'

    def test_no_delta_filter_for_full_import(self):
        hook = MagicMock()
        hook.call_api.return_value = []
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        list(streamer.stream_data("csks", {"import_type": "full"}))

        call_params = hook.call_api.call_args[0][1]
        assert not any(k not in ('limit', 'offset', 'order') for k in call_params)

    def test_wraps_api_error_in_airflow_exception(self):
        hook = MagicMock()
        hook.call_api.side_effect = Exception("connection refused")
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        with pytest.raises(AirflowException, match="connection refused"):
            list(streamer.stream_data("csks", {"import_type": "full"}))

    def test_raises_on_non_list_response(self):
        hook = MagicMock()
        hook.call_api.return_value = {"not": "a list"}
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        with pytest.raises(AirflowException, match="Format réponse inattendu"):
            list(streamer.stream_data("csks", {"import_type": "full"}))

    def test_uses_order_from_primary_key(self):
        hook = MagicMock()
        hook.call_api.return_value = []
        streamer = EntrepotDataStreamer(hook, "https://entrepot/api")
        streamer._get_page_size = MagicMock(return_value=100)

        list(streamer.stream_data("csks", {"import_type": "full", "primary_key": "MANDT,CODE"}))

        call_params = hook.call_api.call_args[0][1]
        assert call_params['order'] == 'mandt,code'
