"""
Tests unitaires pour AMUETableFilter
"""
import pytest
from unittest.mock import MagicMock, patch


class TestTableFilterInit:
    """Tests pour l'initialisation de AMUETableFilter"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_init_with_config(self):
        """Initialisation avec configuration fournie (sans chargement BDD)"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'primary_key': 'id'},
            {'table_name': 'PRKS', 'primary_key': 'code'}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        assert len(filter_obj.tables_config) == 2
        assert filter_obj.tables_config[0]['table_name'] == 'CSKS'
        assert filter_obj._last_report_start == ''

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    @patch('common.application.admin_state_manager.AdminStateManager')
    @patch('common.application.table_config_manager.TableConfigManager')
    def test_init_load_config(self, mock_tcm_cls, mock_admin_cls):
        """Initialisation charge la config et last_report_start depuis la BDD"""
        mock_tcm = MagicMock()
        mock_tcm_cls.return_value = mock_tcm
        mock_tcm.get_tables_config.return_value = [
            {'table_name': 'CSKS', 'primary_key': 'id', 'enable': True,
             'delta': '', 'fingerprint_API': '', 'fingerprint_local': ''}
        ]

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin
        mock_admin.get_last_report_start.return_value = '2026-02-17T10:08:19+00:00'

        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter()

        assert len(filter_obj.tables_config) == 1
        assert filter_obj._last_report_start == '2026-02-17T10:08:19+00:00'


class TestTableFilterCheckTablesExist:
    """Tests pour _check_tables_exist_in_status"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_all_tables_exist(self):
        """Toutes les tables existent dans le statut"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS'},
            {'table_name': 'PRKS'}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {
            'CSKS': {'status': 'OK'},
            'PRKS': {'status': 'OK'}
        }

        missing = filter_obj._check_tables_exist_in_status(current_status)

        assert len(missing) == 0

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_some_tables_missing(self):
        """Certaines tables sont manquantes"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS'},
            {'table_name': 'PRKS'},
            {'table_name': 'UNKNOWN'}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {
            'CSKS': {'status': 'OK'},
            'PRKS': {'status': 'OK'}
        }

        missing = filter_obj._check_tables_exist_in_status(current_status)

        assert 'UNKNOWN' in missing

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_table_status_not_ok(self):
        """Table avec statut != OK est considérée manquante"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS'},
            {'table_name': 'PRKS'}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {
            'CSKS': {'status': 'OK'},
            'PRKS': {'status': 'KO'}  # Statut non OK
        }

        missing = filter_obj._check_tables_exist_in_status(current_status)

        assert 'PRKS' in missing


class TestTableFilterFilterTables:
    """Tests pour filter_tables"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_full_import(self):
        """Tables sans delta = full import même avec last_report_start"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'primary_key': 'id', 'delta': ''},
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)
        filter_obj._last_report_start = '2026-02-17T10:08:19+00:00'

        current_status = {
            'CSKS': {'status': 'OK', 'mode': 'FULL'},
        }

        result = filter_obj.filter_tables(current_status)

        assert len(result) == 1
        csks = result[0]
        assert csks['import_type'] == 'full'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_differential_with_report_start(self):
        """Table avec delta + last_report_start = delta"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'PRKS', 'primary_key': 'code', 'delta': 'date_modif'},
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)
        filter_obj._last_report_start = '2026-02-17T10:08:19+00:00'

        current_status = {
            'PRKS': {'status': 'OK', 'mode': 'DELTA'},
        }

        result = filter_obj.filter_tables(current_status)

        assert len(result) == 1
        prks = result[0]
        assert prks['import_type'] == 'delta'
        assert prks['last_import'] == '2026-02-17T10:08:19+00:00'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_no_report_start_forces_full(self):
        """Sans last_report_start, tables delta importées en full"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'PRKS', 'primary_key': 'code', 'delta': 'date_modif'},
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)
        filter_obj._last_report_start = ''  # Pas de timestamp global

        current_status = {
            'PRKS': {'status': 'OK', 'mode': 'FULL'},
        }

        result = filter_obj.filter_tables(current_status)

        assert len(result) == 1
        assert result[0]['import_type'] == 'full'
        assert 'last_import' not in result[0]

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_missing_raises_error(self):
        """Tables manquantes lèvent une erreur"""
        from amue.application.table_management.table_filter import AMUETableFilter, TableNotFoundError

        tables_config = [
            {'table_name': 'CSKS'},
            {'table_name': 'UNKNOWN'}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {
            'CSKS': {'status': 'OK'}
        }

        with pytest.raises(TableNotFoundError) as exc_info:
            filter_obj.filter_tables(current_status)

        assert 'UNKNOWN' in exc_info.value.missing_tables


class TestTableFilterEnrichConfig:
    """Tests pour _enrich_table_config"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_enrich_table_config_defaults(self):
        """Enrichissement ajoute les valeurs par défaut (sans last_import)"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])

        table_config = {'table_name': 'CSKS'}
        current_status = {'status': 'OK', 'mode': 'FULL'}

        enriched = filter_obj._enrich_table_config(table_config, current_status)

        assert enriched['primary_key'] == ''
        assert enriched['delta'] == ''
        assert enriched['fingerprint_API'] == ''
        assert enriched['fingerprint_local'] == ''
        assert enriched['current_status'] == current_status
        # last_import n'est pas injecté à l'enrichissement — seulement dans _should_process_table
        assert 'last_import' not in enriched

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_enrich_table_config_needs_pk_update(self):
        """Enrichissement détecte si PK doit être mis à jour"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])

        # Sans primary_key -> needs_pk_update = True
        table_config = {'table_name': 'CSKS'}
        enriched = filter_obj._enrich_table_config(table_config, {'status': 'OK'})
        assert enriched['needs_pk_update'] is True

        # Avec primary_key -> needs_pk_update = False
        table_config = {'table_name': 'CSKS', 'primary_key': 'id'}
        enriched = filter_obj._enrich_table_config(table_config, {'status': 'OK'})
        assert enriched['needs_pk_update'] is False

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_enrich_table_config_extracts_table_finish(self):
        """Enrichissement extrait table_finish depuis le statut API"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])

        # Avec finish dans le statut
        table_config = {'table_name': 'CSKS'}
        current_status = {'status': 'OK', 'mode': 'FULL', 'finish': '2024-01-15 03:45:00'}
        enriched = filter_obj._enrich_table_config(table_config, current_status)
        assert enriched['table_finish'] == '2024-01-15 03:45:00'

        # Sans finish dans le statut
        current_status_no_finish = {'status': 'OK', 'mode': 'FULL'}
        enriched2 = filter_obj._enrich_table_config(table_config, current_status_no_finish)
        assert enriched2['table_finish'] == ''


class TestTableFilterShouldProcess:
    """Tests pour _should_process_table"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_should_process_ok_status(self):
        """Table avec statut OK doit être traitée"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])

        table_config = {
            'table_name': 'CSKS',
            'current_status': {'status': 'OK'}
        }

        result = filter_obj._should_process_table(table_config)

        assert result is True
        assert table_config['to_process'] is True

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_should_not_process_ko_status(self):
        """Table avec statut KO ne doit pas être traitée"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])

        table_config = {
            'table_name': 'CSKS',
            'current_status': {'status': 'KO'}
        }

        result = filter_obj._should_process_table(table_config)

        assert result is False

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_import_type_full_no_delta(self):
        """Import type full si pas de colonne delta"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])
        filter_obj._last_report_start = '2026-02-17T10:08:19+00:00'

        table_config = {
            'table_name': 'CSKS',
            'current_status': {'status': 'OK'},
            'delta': ''
        }

        filter_obj._should_process_table(table_config)

        assert table_config['import_type'] == 'full'
        assert 'last_import' not in table_config

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_import_type_full_no_report_start(self):
        """Import type full si pas de last_report_start même avec delta"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])
        filter_obj._last_report_start = ''

        table_config = {
            'table_name': 'CSKS',
            'current_status': {'status': 'OK'},
            'delta': 'date_modif'
        }

        filter_obj._should_process_table(table_config)

        assert table_config['import_type'] == 'full'
        assert 'last_import' not in table_config

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_import_type_differential(self):
        """Import type delta si last_report_start et delta présents"""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])
        filter_obj._last_report_start = '2026-02-17T10:08:19+00:00'

        table_config = {
            'table_name': 'CSKS',
            'current_status': {'status': 'OK'},
            'delta': 'date_modif'
        }

        filter_obj._should_process_table(table_config)

        assert table_config['import_type'] == 'delta'
        assert table_config['last_import'] == '2026-02-17T10:08:19+00:00'


class TestTableNotFoundError:
    """Tests pour TableNotFoundError exception"""

    def test_exception_message(self):
        """Message d'exception formaté correctement"""
        from amue.application.table_management.table_filter import TableNotFoundError

        exc = TableNotFoundError(
            missing_tables=['TABLE1', 'TABLE2'],
            configured_count=5,
            found_count=3
        )

        assert exc.missing_tables == ['TABLE1', 'TABLE2']
        assert exc.configured_count == 5
        assert exc.found_count == 3
        assert 'TABLE1' in str(exc)
        assert 'TABLE2' in str(exc)
        assert '2 table(s)' in str(exc)


class TestTableFilterLoadConfig:
    """Tests pour _load_config"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    @patch('common.application.admin_state_manager.AdminStateManager')
    @patch('common.application.table_config_manager.TableConfigManager')
    def test_load_config_from_db(self, mock_tcm_cls, mock_admin_cls):
        """Charge une configuration depuis la BDD"""
        mock_tcm = MagicMock()
        mock_tcm_cls.return_value = mock_tcm
        mock_tcm.get_tables_config.return_value = [
            {'table_name': 'CSKS', 'primary_key': 'id', 'enable': True,
             'delta': '', 'fingerprint_API': '', 'fingerprint_local': ''}
        ]

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin
        mock_admin.get_last_report_start.return_value = None

        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter()

        assert len(filter_obj.tables_config) == 1
        assert filter_obj.tables_config[0]['table_name'] == 'CSKS'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    @patch('common.application.admin_state_manager.AdminStateManager')
    @patch('common.application.table_config_manager.TableConfigManager')
    def test_load_config_empty(self, mock_tcm_cls, mock_admin_cls):
        """Config vide lève ValueError (aucune table configurée)"""
        import pytest
        mock_tcm = MagicMock()
        mock_tcm_cls.return_value = mock_tcm
        mock_tcm.get_tables_config.return_value = []

        mock_admin = MagicMock()
        mock_admin_cls.return_value = mock_admin
        mock_admin.get_last_report_start.return_value = None

        from amue.application.table_management.table_filter import AMUETableFilter

        with pytest.raises(ValueError, match="Aucune table configurée"):
            AMUETableFilter()


class TestTableFilterDefensiveGuards:
    """Tests pour les gardes défensives sur des entrées malformées."""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_split_by_enable_skips_non_dict_entries(self):
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = ['not_a_dict', {'table_name': 'CSKS'}]
        filter_obj = AMUETableFilter(tables_config=tables_config)

        enabled, disabled = filter_obj._split_by_enable_status()

        assert len(enabled) == 1
        assert enabled[0]['table_name'] == 'CSKS'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_check_tables_exist_skips_non_dict_and_no_name_entries(self):
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = []
        filter_obj = AMUETableFilter(tables_config=tables_config)

        missing = filter_obj._check_tables_exist_in_status(
            {'CSKS': {'status': 'OK'}},
            ['not_a_dict', {'no_table_name': True}, {'table_name': 'CSKS'}],
        )

        assert missing == []

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_skips_enabled_entries_without_table_name(self):
        """Une entrée dict mais sans 'table_name' passe _split_by_enable_status (qui ne
        vérifie que isinstance dict) mais est ignorée par filter_tables lui-même."""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[])
        filter_obj.tables_config = [{'enable': True}, {'table_name': 'CSKS', 'delta': ''}]

        result = filter_obj.filter_tables({'CSKS': {'status': 'OK', 'mode': 'FULL'}})

        assert len(result) == 1
        assert result[0]['table_name'] == 'CSKS'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_logs_skip_when_should_not_process(self):
        """Si _should_process_table renvoie False, la table est journalisée 'Skip' et exclue."""
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS', 'delta': ''}])
        filter_obj._should_process_table = MagicMock(return_value=False)

        result = filter_obj.filter_tables({'CSKS': {'status': 'OK', 'mode': 'FULL'}})

        assert result == []


class TestTableFilterNotificationServiceInit:
    def test_init_instantiates_notification_service_when_available(self):
        """Quand NotificationService est disponible (pas None), __init__ l'instancie."""
        from amue.application.table_management.table_filter import AMUETableFilter

        mock_service_cls = MagicMock()
        with patch('amue.application.table_management.table_filter.NotificationService', mock_service_cls):
            filter_obj = AMUETableFilter(tables_config=[])

        assert filter_obj.notification_service == mock_service_cls.return_value
        mock_service_cls.assert_called_once()


class TestTableFilterSendMissingTablesNotification:
    """Tests pour _send_missing_tables_notification (deux chemins : service dispo / fallback)."""

    def test_uses_notification_service_when_available(self):
        from amue.application.table_management.table_filter import AMUETableFilter

        mock_service_cls = MagicMock()
        with patch('amue.application.table_management.table_filter.NotificationService', mock_service_cls):
            filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS'}])

        filter_obj._send_missing_tables_notification(['CSKS'], {'OTHER': {'status': 'OK'}})

        filter_obj.notification_service.notify_error.assert_called_once()
        error_data = filter_obj.notification_service.notify_error.call_args[0][0]
        assert error_data['error_type'] == 'TableNotFoundError'

    def test_notify_error_failure_is_logged_and_swallowed(self):
        from amue.application.table_management.table_filter import AMUETableFilter

        mock_service_cls = MagicMock()
        with patch('amue.application.table_management.table_filter.NotificationService', mock_service_cls):
            filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS'}])
        filter_obj.notification_service.notify_error.side_effect = Exception("SMTP down")

        # Ne doit pas lever malgré l'échec d'envoi
        filter_obj._send_missing_tables_notification(['CSKS'], {'OTHER': {'status': 'OK'}})

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    @patch('amue.application.table_management.table_filter.send_failure_notification')
    def test_fallback_uses_send_failure_notification_when_service_unavailable(self, mock_send_failure):
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS'}])

        filter_obj._send_missing_tables_notification(['CSKS'], {'OTHER': {'status': 'OK'}})

        mock_send_failure.assert_called_once()

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    @patch('amue.application.table_management.table_filter.send_failure_notification')
    def test_fallback_failure_is_logged_and_swallowed(self, mock_send_failure):
        """send_failure_notification lève -> loggé, pas propagé (best-effort)."""
        from amue.application.table_management.table_filter import AMUETableFilter

        mock_send_failure.side_effect = Exception("pas de contexte Airflow")
        filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS'}])

        # Ne doit pas lever malgré l'échec du fallback
        filter_obj._send_missing_tables_notification(['CSKS'], {'OTHER': {'status': 'OK'}})


class TestTableFilterBuildMissingTablesErrorMessage:
    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_truncates_available_tables_list_beyond_twenty(self):
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS'}])
        current_status = {f'TABLE{i}': {'status': 'OK'} for i in range(25)}

        message = filter_obj._build_missing_tables_error_message(['UNKNOWN'], current_status)

        assert 'et 5 autres tables' in message

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_no_truncation_message_with_twenty_or_fewer(self):
        from amue.application.table_management.table_filter import AMUETableFilter

        filter_obj = AMUETableFilter(tables_config=[{'table_name': 'CSKS'}])
        current_status = {f'TABLE{i}': {'status': 'OK'} for i in range(10)}

        message = filter_obj._build_missing_tables_error_message(['UNKNOWN'], current_status)

        assert 'autres tables' not in message


class TestTableFilterLoadLastReportStart:
    @patch('amue.application.table_management.table_filter.NotificationService', None)
    @patch('common.application.admin_state_manager.AdminStateManager')
    def test_returns_empty_string_when_admin_state_manager_raises(self, mock_admin_cls):
        from amue.application.table_management.table_filter import AMUETableFilter

        mock_admin_cls.return_value.get_last_report_start.side_effect = Exception("DB indisponible")

        filter_obj = AMUETableFilter(tables_config=[])
        result = filter_obj._load_last_report_start()

        assert result == ''


class TestTableFilterEnableAttribute:
    """Tests pour l'attribut 'enable' des tables"""

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_split_by_enable_all_enabled(self):
        """Toutes les tables sont activées par défaut"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS'},  # enable non défini = True
            {'table_name': 'PRKS', 'enable': True}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)
        enabled, disabled = filter_obj._split_by_enable_status()

        assert len(enabled) == 2
        assert len(disabled) == 0

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_split_by_enable_some_disabled(self):
        """Tables avec enable=false sont dans la liste disabled"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'enable': True},
            {'table_name': 'PRKS', 'enable': False},
            {'table_name': 'COST'}  # enable non défini = True
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)
        enabled, disabled = filter_obj._split_by_enable_status()

        assert len(enabled) == 2
        assert len(disabled) == 1
        assert disabled[0]['table_name'] == 'PRKS'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_split_by_enable_string_values(self):
        """Gestion des valeurs string pour enable"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'enable': 'true'},
            {'table_name': 'PRKS', 'enable': 'false'},
            {'table_name': 'COST', 'enable': 'yes'},
            {'table_name': 'BKPF', 'enable': '1'},
            {'table_name': 'BSEG', 'enable': 'oui'}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)
        enabled, disabled = filter_obj._split_by_enable_status()

        assert len(enabled) == 4  # CSKS, COST, BKPF, BSEG
        assert len(disabled) == 1  # PRKS

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_ignores_disabled(self):
        """filter_tables ignore les tables désactivées"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'enable': True, 'primary_key': 'id', 'delta': ''},
            {'table_name': 'PRKS', 'enable': False, 'primary_key': 'code', 'delta': ''},
            {'table_name': 'COST', 'primary_key': 'id', 'delta': ''}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {
            'CSKS': {'status': 'OK', 'mode': 'FULL'},
            'COST': {'status': 'OK', 'mode': 'FULL'}
            # PRKS n'est pas dans le statut car désactivée
        }

        result = filter_obj.filter_tables(current_status)

        # Seules CSKS et COST sont retournées (PRKS est désactivée)
        assert len(result) == 2
        table_names = [t['table_name'] for t in result]
        assert 'CSKS' in table_names
        assert 'COST' in table_names
        assert 'PRKS' not in table_names

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_disabled_not_checked_in_status(self):
        """Tables désactivées ne sont pas vérifiées dans le statut API"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'enable': True, 'primary_key': 'id', 'delta': ''},
            {'table_name': 'UNKNOWN', 'enable': False}  # Désactivée, ne devrait pas causer d'erreur
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {
            'CSKS': {'status': 'OK', 'mode': 'FULL'}
            # UNKNOWN n'existe pas mais c'est OK car désactivée
        }

        # Ne devrait pas lever d'exception
        result = filter_obj.filter_tables(current_status)

        assert len(result) == 1
        assert result[0]['table_name'] == 'CSKS'

    @patch('amue.application.table_management.table_filter.NotificationService', None)
    def test_filter_tables_all_disabled(self):
        """Toutes les tables désactivées retourne liste vide"""
        from amue.application.table_management.table_filter import AMUETableFilter

        tables_config = [
            {'table_name': 'CSKS', 'enable': False},
            {'table_name': 'PRKS', 'enable': False}
        ]

        filter_obj = AMUETableFilter(tables_config=tables_config)

        current_status = {}

        result = filter_obj.filter_tables(current_status)

        assert len(result) == 0
