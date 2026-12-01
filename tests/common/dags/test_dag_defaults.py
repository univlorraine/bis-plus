# tests/common/dags/test_dag_defaults.py
"""Tests unitaires pour les defaults partagés de DAGs (dag_defaults.py)."""
from datetime import timedelta

from common.dags.dag_defaults import DEFAULT_START_DATE, standard_default_args


class TestStandardDefaultArgs:
    """Tests pour standard_default_args()."""

    def test_returns_baseline_args_without_callback(self):
        """Sans on_failure_callback, les args de base sont retournés sans la clé."""
        args = standard_default_args()

        assert args == {
            'owner': 'airflow',
            'retries': 0,
            'retry_delay': timedelta(minutes=5),
        }
        assert 'on_failure_callback' not in args

    def test_includes_callback_when_provided(self):
        """on_failure_callback est injecté dans les args quand fourni."""
        def my_callback(context):
            pass

        args = standard_default_args(on_failure_callback=my_callback)

        assert args['on_failure_callback'] is my_callback

    def test_overrides_replace_baseline_values(self):
        """Les overrides remplacent les valeurs par défaut (ex: retries, owner)."""
        args = standard_default_args(retries=3, owner='amue')

        assert args['retries'] == 3
        assert args['owner'] == 'amue'

    def test_overrides_can_add_new_keys(self):
        """Les overrides peuvent ajouter des clés absentes des defaults."""
        args = standard_default_args(execution_timeout=timedelta(hours=1))

        assert args['execution_timeout'] == timedelta(hours=1)


class TestDefaultStartDate:
    """Tests pour la constante DEFAULT_START_DATE."""

    def test_is_2024_01_01_europe_paris(self):
        """DEFAULT_START_DATE est fixée au 2024-01-01 en Europe/Paris."""
        assert DEFAULT_START_DATE.year == 2024
        assert DEFAULT_START_DATE.month == 1
        assert DEFAULT_START_DATE.day == 1
        assert str(DEFAULT_START_DATE.timezone_name) == 'Europe/Paris'
