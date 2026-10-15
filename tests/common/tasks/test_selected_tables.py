"""Tests pour require_selected_tables (garde-fou partagé AMUE/ECC)."""
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException

from common.tasks.selected_tables import require_selected_tables


class TestRequireSelectedTables:
    """Tests pour require_selected_tables."""

    @patch('common.tasks.selected_tables.get_current_context')
    def test_returns_selected_tables_from_dag_run_conf(self, mock_get_ctx):
        """Retourne la liste telle que soumise dans dag_run.conf."""
        dag_run = MagicMock()
        dag_run.conf = {'selected_tables': ['CSKS', 'BUKRS']}
        mock_get_ctx.return_value = {'dag_run': dag_run}

        result = require_selected_tables()

        assert result == ['CSKS', 'BUKRS']

    @patch('common.tasks.selected_tables.get_current_context')
    def test_raises_when_selected_tables_missing(self, mock_get_ctx):
        """Lève AirflowException si selected_tables est absent de dag_run.conf."""
        dag_run = MagicMock()
        dag_run.conf = {}
        mock_get_ctx.return_value = {'dag_run': dag_run}

        with pytest.raises(AirflowException, match="selected_tables est requis"):
            require_selected_tables()

    @patch('common.tasks.selected_tables.get_current_context')
    def test_raises_when_selected_tables_empty_list(self, mock_get_ctx):
        """Lève AirflowException si selected_tables est une liste vide."""
        dag_run = MagicMock()
        dag_run.conf = {'selected_tables': []}
        mock_get_ctx.return_value = {'dag_run': dag_run}

        with pytest.raises(AirflowException, match="selected_tables est requis"):
            require_selected_tables()

    @patch('common.tasks.selected_tables.get_current_context')
    def test_raises_when_no_dag_run(self, mock_get_ctx):
        """Lève AirflowException si dag_run est absent du contexte."""
        mock_get_ctx.return_value = {'dag_run': None}

        with pytest.raises(AirflowException, match="selected_tables est requis"):
            require_selected_tables()

    @patch('common.tasks.selected_tables.get_current_context')
    def test_raises_when_conf_is_none(self, mock_get_ctx):
        """Lève AirflowException si dag_run.conf est None (déclenchement sans config)."""
        dag_run = MagicMock()
        dag_run.conf = None
        mock_get_ctx.return_value = {'dag_run': dag_run}

        with pytest.raises(AirflowException, match="selected_tables est requis"):
            require_selected_tables()
