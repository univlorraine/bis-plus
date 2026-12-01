# tests/amue/tasks/discovery_dag/test_trigger_setup_if_needed.py
"""Tests unitaires pour la task trigger_setup_if_needed."""


class TestTriggerSetupIfNeeded:
    """Tests pour la task de déclenchement conditionnel de amue_table_setup."""

    def test_true_when_tables_added_and_trigger_enabled(self):
        """Déclenche si des tables ont été ajoutées et trigger_setup n'est pas désactivé."""
        from amue.tasks.discovery_dag.trigger_setup_if_needed import trigger_setup_if_needed

        result = trigger_setup_if_needed.function(['LFA1'], params={'trigger_setup': True})

        assert result is True

    def test_true_by_default_when_param_absent(self):
        """trigger_setup absent du Param : comportement par défaut = déclencher."""
        from amue.tasks.discovery_dag.trigger_setup_if_needed import trigger_setup_if_needed

        result = trigger_setup_if_needed.function(['LFA1'], params={})

        assert result is True

    def test_false_when_no_table_added(self):
        """Pas de déclenchement si added est vide, même si trigger_setup=True."""
        from amue.tasks.discovery_dag.trigger_setup_if_needed import trigger_setup_if_needed

        result = trigger_setup_if_needed.function([], params={'trigger_setup': True})

        assert result is False

    def test_false_when_trigger_setup_disabled(self):
        """Pas de déclenchement si trigger_setup=False, même avec des tables ajoutées."""
        from amue.tasks.discovery_dag.trigger_setup_if_needed import trigger_setup_if_needed

        result = trigger_setup_if_needed.function(['LFA1'], params={'trigger_setup': False})

        assert result is False
