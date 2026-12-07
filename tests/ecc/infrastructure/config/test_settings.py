# tests/ecc/infrastructure/config/test_settings.py
"""Tests unitaires pour la configuration ECC (settings.py)."""
from unittest.mock import patch

MODULE = 'ecc.infrastructure.config.settings'


class TestGetEccBatchSize:
    @patch(f'{MODULE}.VarMgr')
    def test_returns_configured_value(self, mock_varmgr):
        from ecc.infrastructure.config.settings import get_ecc_batch_size

        mock_varmgr.get_int.return_value = 2000
        assert get_ecc_batch_size() == 2000

    @patch(f'{MODULE}.VarMgr')
    def test_falls_back_to_default(self, mock_varmgr):
        from ecc.infrastructure.config.settings import ECCDefaults, get_ecc_batch_size

        mock_varmgr.get_int.side_effect = lambda key, default, min_value=None: default
        assert get_ecc_batch_size() == ECCDefaults.IMPORT_BATCH_SIZE


class TestGetEccRecipients:
    @patch(f'{MODULE}.VarMgr')
    def test_returns_parsed_recipients(self, mock_varmgr):
        from ecc.infrastructure.config.settings import get_ecc_recipients

        mock_varmgr.get.return_value = 'admin@example.com, backup@example.com'
        assert get_ecc_recipients() == ['admin@example.com', 'backup@example.com']

    @patch(f'{MODULE}.VarMgr')
    def test_returns_empty_list_when_not_configured(self, mock_varmgr):
        from ecc.infrastructure.config.settings import get_ecc_recipients

        mock_varmgr.get.return_value = None
        assert get_ecc_recipients() == []
