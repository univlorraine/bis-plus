"""
Tests unitaires pour ViewSwitcher
"""
import pytest
from pathlib import Path
from unittest.mock import MagicMock, patch

# Répertoire inexistant pour isoler les tests des vues custom réelles
_NO_CUSTOM_VIEWS = Path("/nonexistent/custom_views")


class TestViewSwitcherInit:
    """Tests pour l'initialisation de ViewSwitcher"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_init_default_hook(self, mock_create_hook):
        """Utilise le hook par défaut si non fourni"""
        mock_postgres_hook = MagicMock()
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()

        assert switcher.postgres_hook == mock_postgres_hook
        mock_create_hook.assert_called_once_with(schema='public')

    def test_init_custom_hook(self):
        """Utilise le hook personnalisé si fourni"""
        mock_postgres_hook = MagicMock()

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=mock_postgres_hook)

        assert switcher.postgres_hook == mock_postgres_hook


class TestViewSwitcherGetTables:
    """Tests pour la récupération des tables"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_tables_in_schema(self, mock_create_hook):
        """Liste les tables dans un schéma"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = [
            ('csks',),
            ('prps',),
            ('fmbl',)
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        tables = switcher.get_tables_in_schema('splus_blue')

        assert tables == ['csks', 'prps', 'fmbl']
        mock_postgres_hook.get_records.assert_called_once()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_tables_empty(self, mock_create_hook):
        """Retourne liste vide si pas de tables"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = []
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        tables = switcher.get_tables_in_schema('splus_blue')

        assert tables == []

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_views_in_schema(self, mock_create_hook):
        """Liste les vues dans un schéma"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = [
            ('csks',),
            ('prps',)
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        views = switcher.get_views_in_schema('splus')

        assert views == ['csks', 'prps']


class TestViewSwitcherSwitch:
    """Tests pour le switch des vues"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_switch_views_to_schema_success(self, mock_create_hook):
        """Switch réussi vers un schéma - 2 appels par table (DROP + CREATE)"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        # 1er appel: tables; 2e: toutes les colonnes en batch (table_name, column_name)
        mock_postgres_hook.get_records.side_effect = [
            [('csks',), ('prps',)],
            [('csks', 'bukrs'), ('csks', 'kostl'), ('csks', 'datbi'),
             ('prps', 'kokrs'), ('prps', 'belnr')],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        result = switcher.switch_views_to_schema('splus_green')

        assert result is True
        mock_conn.commit.assert_called_once()
        # 2 tables x 2 appels (DROP + CREATE) = 4
        assert mock_cursor.execute.call_count == 4
        mock_cursor.close.assert_called_once()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_switch_views_to_schema_no_tables(self, mock_create_hook):
        """Retourne False si pas de tables"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = []
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.switch_views_to_schema('splus_green')

        assert result is False

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_switch_views_to_schema_error_rollback(self, mock_create_hook):
        """Rollback en cas d'erreur"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = Exception("SQL Error")
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],
            [('csks', 'bukrs'), ('csks', 'kostl')],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        result = switcher.switch_views_to_schema('splus_green')

        assert result is False
        mock_conn.rollback.assert_called_once()
        mock_cursor.close.assert_called_once()

    def test_switch_views_invalid_schema(self):
        """Lève ValueError si le schéma cible n'est pas splus_blue ou splus_green"""
        mock_postgres_hook = MagicMock()

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=mock_postgres_hook)

        with pytest.raises(ValueError, match="Schéma invalide"):
            switcher.switch_views_to_schema('splus_evil')

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_switch_views_single_columns_query(self, mock_create_hook):
        """Une seule requête batch pour toutes les colonnes (pas N+1)"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.side_effect = [
            [('csks',), ('prps',), ('fmbl',)],       # 1er appel : tables
            [                                          # 2e appel : toutes les colonnes
                ('csks', 'bukrs'), ('csks', 'kostl'),
                ('prps', 'posid'),
                ('fmbl', 'bukrs'), ('fmbl', 'gjahr'),
            ],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        result = switcher.switch_views_to_schema('splus_blue')

        assert result is True
        # Exactement 2 appels get_records : 1 tables + 1 batch colonnes
        assert mock_postgres_hook.get_records.call_count == 2


class TestViewSwitcherDropCreate:
    """Tests pour le pattern DROP+CREATE"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_switch_uses_drop_create_not_replace(self, mock_create_hook):
        """Vérifie que le switch utilise DROP+CREATE (2 appels par table)"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],
            [('csks', 'bukrs'), ('csks', 'kostl')],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        switcher.switch_views_to_schema('splus_green')

        # 2 appels pour 1 table : DROP puis CREATE
        assert mock_cursor.execute.call_count == 2

        # Vérifie les objets SQL composés passés à execute
        from psycopg2 import sql as psql
        calls = mock_cursor.execute.call_args_list
        drop_composed = calls[0][0][0]
        create_composed = calls[1][0][0]

        # Les deux sont des objets SQL Composed
        assert isinstance(drop_composed, psql.Composed)
        assert isinstance(create_composed, psql.Composed)

        # Vérifie les templates SQL via les strings internes (items sql.SQL uniquement)
        drop_strings = [s._wrapped if isinstance(s, psql.SQL) else s for s in drop_composed.seq]
        create_strings = [s._wrapped if isinstance(s, psql.SQL) else s for s in create_composed.seq]

        drop_text = ''.join(s for s in drop_strings if isinstance(s, str))
        create_text = ''.join(s for s in create_strings if isinstance(s, str))

        assert 'DROP VIEW IF EXISTS' in drop_text
        assert 'CREATE VIEW' in create_text
        assert 'REPLACE' not in create_text


class TestViewSwitcherGetViewColumns:
    """Tests pour _get_view_columns"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_view_columns_excludes_meta(self, mock_create_hook):
        """Exclut _source et _imported_at"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = [
            ('bukrs',), ('kostl',), ('datbi',)
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        cols = switcher._get_view_columns('csks', 'splus_blue')

        assert cols == ['bukrs', 'kostl', 'datbi']
        # Vérifie que la requête exclut bien les colonnes techniques
        call_args = mock_postgres_hook.get_records.call_args
        query = call_args[0][0]
        assert '_source' in query
        assert '_imported_at' in query

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_all_view_columns_returns_dict(self, mock_create_hook):
        """_get_all_view_columns retourne un dict keyed par table_name"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = [
            ('csks', 'bukrs'),
            ('csks', 'kostl'),
            ('prps', 'posid'),
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher._get_all_view_columns(['csks', 'prps'], 'splus_blue')

        assert result == {'csks': ['bukrs', 'kostl'], 'prps': ['posid']}
        # Vérifie que la requête exclut les colonnes techniques
        call_args = mock_postgres_hook.get_records.call_args
        query = call_args[0][0]
        assert '_source' in query
        assert '_imported_at' in query

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_view_columns_empty(self, mock_create_hook):
        """Retourne liste vide si pas de colonnes"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = []
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        cols = switcher._get_view_columns('csks', 'splus_blue')

        assert cols == []


class TestViewSwitcherVerify:
    """Tests pour la vérification des vues"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_verify_views_point_to_correct(self, mock_create_hook):
        """Vérifie que les vues pointent vers le bon schéma"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = [
            ('csks', 'SELECT * FROM splus_blue.csks'),
            ('prps', 'SELECT * FROM splus_blue.prps')
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.verify_views_point_to('splus_blue')

        assert result is True

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_verify_views_point_to_wrong(self, mock_create_hook):
        """Détecte les vues pointant vers le mauvais schéma"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = [
            ('csks', 'SELECT * FROM splus_green.csks'),  # Mauvais schéma
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.verify_views_point_to('splus_blue')

        assert result is False

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_verify_views_empty(self, mock_create_hook):
        """Retourne True si pas de vues"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.return_value = []
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.verify_views_point_to('splus_blue')

        assert result is True


class TestViewSwitcherCreateView:
    """Tests pour la création de vues individuelles"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_create_view_for_table_success(self, mock_create_hook):
        """Crée une vue avec succès (DROP + CREATE) sans _source ni _imported_at"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.return_value = [('bukrs',), ('kostl',), ('datbi',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.create_view_for_table('csks', 'splus_blue')

        assert result is True
        # 2 appels : DROP + CREATE
        assert mock_cursor.execute.call_count == 2
        mock_conn.commit.assert_called_once()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_create_view_for_table_no_commit(self, mock_create_hook):
        """Crée une vue sans commit (DROP + CREATE)"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.return_value = [('bukrs',), ('kostl',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.create_view_for_table('csks', 'splus_blue', commit=False)

        assert result is True
        # 2 appels : DROP + CREATE
        assert mock_cursor.execute.call_count == 2
        mock_conn.commit.assert_not_called()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_create_view_fallback_select_star_when_no_columns(self, mock_create_hook):
        """Fallback SELECT * si aucune colonne trouvée"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.return_value = []  # Aucune colonne
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.create_view_for_table('csks', 'splus_blue')

        assert result is True
        assert mock_cursor.execute.call_count == 2


class TestViewSwitcherCustomViews:
    """Tests pour le chargement et l'application des vues personnalisées"""

    def test_no_custom_views_dir_is_noop(self):
        """Si le dossier n'existe pas, _load_custom_view_sqls retourne liste vide"""
        mock_postgres_hook = MagicMock()

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(
            postgres_hook=mock_postgres_hook,
            custom_views_dir=Path("/nonexistent/path/custom_views")
        )
        result = switcher._load_custom_view_sqls("splus_green")

        assert result == []

    def test_schema_placeholder_substituted(self, tmp_path):
        """Le placeholder {target_schema} est remplacé par le schéma cible"""
        sql_file = tmp_path / "01_test.sql"
        sql_file.write_text(
            "DROP VIEW IF EXISTS splus.v_test;\n"
            "CREATE VIEW splus.v_test AS SELECT id FROM {target_schema}.csks;",
            encoding="utf-8"
        )

        mock_postgres_hook = MagicMock()

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=mock_postgres_hook, custom_views_dir=tmp_path)
        sqls = switcher._load_custom_view_sqls("splus_green")

        assert len(sqls) == 1
        assert "{target_schema}" not in sqls[0]
        assert "splus_green" in sqls[0]
        assert "splus_blue" not in sqls[0]

    def test_custom_views_sorted_alphabetically(self, tmp_path):
        """Les fichiers sont exécutés dans l'ordre alphabétique"""
        (tmp_path / "02_b.sql").write_text("SELECT 2 FROM {target_schema}.t;", encoding="utf-8")
        (tmp_path / "01_a.sql").write_text("SELECT 1 FROM {target_schema}.t;", encoding="utf-8")
        (tmp_path / "03_c.sql").write_text("SELECT 3 FROM {target_schema}.t;", encoding="utf-8")

        mock_postgres_hook = MagicMock()

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=mock_postgres_hook, custom_views_dir=tmp_path)
        sqls = switcher._load_custom_view_sqls("splus_blue")

        assert len(sqls) == 3
        assert "SELECT 1" in sqls[0]
        assert "SELECT 2" in sqls[1]
        assert "SELECT 3" in sqls[2]

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_custom_views_applied_individually(self, mock_create_hook, tmp_path):
        """Les vues custom sont exécutées une à une avec leur propre commit (best-effort)"""
        sql_file = tmp_path / "01_custom.sql"
        sql_file.write_text(
            "DROP VIEW IF EXISTS splus.custom_v;\n"
            "CREATE VIEW splus.custom_v AS SELECT id FROM {target_schema}.csks;",
            encoding="utf-8"
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        # 1er appel: tables; 2e: colonnes en batch; 3e: périmètre des vues gérées
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],
            [('csks', 'bukrs'), ('csks', 'kostl')],
            [('csks',)],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.switch_views_to_schema('splus_green')

        assert result is True
        # 2 appels pour csks (DROP + CREATE) + 1 appel pour la vue custom = 3
        assert mock_cursor.execute.call_count == 3
        # 2 commits : 1 pour les vues standard, 1 pour la vue custom (best-effort)
        assert mock_conn.commit.call_count == 2

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_custom_views_dir_empty_no_extra_calls(self, mock_create_hook, tmp_path):
        """Un dossier custom_views vide ne génère pas d'appels cursor supplémentaires"""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],
            [('csks', 'bukrs')],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)  # dossier vide
        result = switcher.switch_views_to_schema('splus_green')

        assert result is True
        # Exactement 2 appels (DROP + CREATE pour csks), rien de plus
        assert mock_cursor.execute.call_count == 2

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_custom_view_referencing_splus_is_rejected_without_executing(self, mock_create_hook, tmp_path):
        """Une vue custom qui LIT depuis splus.<vue> (vue-de-vue) est rejetée avant exécution,
        sans bloquer les autres fichiers (best-effort)."""
        bad_file = tmp_path / "01_bad.sql"
        bad_file.write_text(
            "DROP VIEW IF EXISTS splus.v_bad;\n"
            "CREATE VIEW splus.v_bad AS SELECT * FROM splus.v_other;",
            encoding="utf-8",
        )
        good_file = tmp_path / "02_good.sql"
        good_file.write_text(
            "DROP VIEW IF EXISTS splus.v_good;\n"
            "CREATE VIEW splus.v_good AS SELECT id FROM {target_schema}.csks;",
            encoding="utf-8",
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        # v_other est une vue auto-générée (présente dans le schéma cible)
        mock_postgres_hook.get_records.return_value = [('v_other',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.refresh_custom_views('splus_green')

        assert result["ok"] == 1
        assert result["ko"] == 1
        assert result["files_processed"] == ["02_good.sql"]
        assert result["files_failed"][0]["filename"] == "01_bad.sql"
        assert "vue-de-vue" in result["files_failed"][0]["error"]
        # Seul le fichier valide a réellement été exécuté contre la base
        assert mock_cursor.execute.call_count == 1
        executed_sql = mock_cursor.execute.call_args[0][0]
        assert "v_good" in executed_sql

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_custom_view_reading_allowed_splus_table_is_not_rejected(self, mock_create_hook, tmp_path):
        """Une vue custom qui lit une TABLE réelle de splus (ex: splus.login, hors blue/green)
        est autorisée : seule la lecture d'une splus.<vue> gérée par le switch est interdite."""
        good_file = tmp_path / "01_login.sql"
        good_file.write_text(
            "DROP VIEW IF EXISTS splus.v_auth;\n"
            "CREATE VIEW splus.v_auth AS\n"
            "    SELECT u.uid FROM {target_schema}.agr_users a\n"
            "    JOIN splus.login u ON a.uname = u.bname;",
            encoding="utf-8",
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        # Tables du schéma cible : 'login' n'en fait pas partie (table réelle hors blue/green)
        mock_postgres_hook.get_records.return_value = [('agr_users',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.refresh_custom_views('splus_green')

        assert result["ko"] == 0
        assert result["files_processed"] == ["01_login.sql"]
        assert mock_cursor.execute.call_count == 1

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_custom_view_reading_any_real_splus_table_is_allowed(self, mock_create_hook, tmp_path):
        """La règle n'est pas une liste de noms : toute table réelle de splus hors blue/green
        est acceptée, sans avoir à l'ajouter au code."""
        sql_file = tmp_path / "01_ref.sql"
        sql_file.write_text(
            "DROP VIEW IF EXISTS splus.v_ref;\n"
            "CREATE VIEW splus.v_ref AS\n"
            "    SELECT c.id FROM {target_schema}.csks c\n"
            "    JOIN splus.referential_metier r ON c.id = r.id;",
            encoding="utf-8",
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.return_value = [('csks',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.refresh_custom_views('splus_green')

        assert result["ko"] == 0
        assert result["files_processed"] == ["01_ref.sql"]


class TestViewSwitcherCurrentTarget:
    """Tests pour la détection du schéma cible actuel"""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_current_target_schema_blue(self, mock_create_hook):
        """Détecte splus_blue comme schéma cible"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_first.return_value = ('SELECT * FROM splus_blue.csks',)
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.get_current_target_schema()

        assert result == 'splus_blue'

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_current_target_schema_green(self, mock_create_hook):
        """Détecte splus_green comme schéma cible"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_first.return_value = ('SELECT * FROM splus_green.csks',)
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.get_current_target_schema()

        assert result == 'splus_green'

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_current_target_schema_none(self, mock_create_hook):
        """Retourne None si pas de vues"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_first.return_value = None
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.get_current_target_schema()

        assert result is None

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_get_current_target_schema_unrecognized_definition(self, mock_create_hook):
        """view_definition ne contenant ni splus_blue ni splus_green -> None (garde défensive)"""
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_first.return_value = ("SELECT * FROM something_else",)
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.get_current_target_schema()

        assert result is None


class TestViewSwitcherDropView:
    """Tests pour drop_view."""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_drop_view_success(self, mock_create_hook):
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.drop_view('csks')

        assert result is True
        mock_cursor.execute.assert_called_once()
        mock_conn.commit.assert_called_once()
        mock_cursor.close.assert_called_once()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_drop_view_without_commit(self, mock_create_hook):
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.drop_view('csks', commit=False)

        assert result is True
        mock_conn.commit.assert_not_called()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_drop_view_error_rolls_back(self, mock_create_hook):
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = Exception("boom")
        mock_conn.cursor.return_value = mock_cursor
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.drop_view('csks')

        assert result is False
        mock_conn.rollback.assert_called_once()

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_drop_view_error_without_commit_does_not_rollback(self, mock_create_hook):
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = Exception("boom")
        mock_conn.cursor.return_value = mock_cursor
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.drop_view('csks', commit=False)

        assert result is False
        mock_conn.rollback.assert_not_called()


class TestViewSwitcherCreateViewError:
    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_create_view_error_rolls_back_when_commit_true(self, mock_create_hook):
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = [None, Exception("boom")]
        mock_conn.cursor.return_value = mock_cursor
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.return_value = [('bukrs',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher()
        result = switcher.create_view_for_table('csks', 'splus_blue')

        assert result is False
        mock_conn.rollback.assert_called_once()


class TestViewSwitcherRefreshCustomViewsErrors:
    def test_raises_on_invalid_target_schema(self):
        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=MagicMock())

        with pytest.raises(ValueError, match="Schéma invalide"):
            switcher.refresh_custom_views('splus_evil')

    def test_raises_when_custom_views_dir_missing(self):
        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=MagicMock(), custom_views_dir=_NO_CUSTOM_VIEWS)

        with pytest.raises(FileNotFoundError, match="introuvable"):
            switcher.refresh_custom_views('splus_blue')


class TestViewSwitcherValidateCustomViews:
    """Tests pour validate_custom_views() (dry-run : ./manage.sh validate-custom-views)."""

    def test_raises_on_invalid_target_schema(self):
        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=MagicMock())

        with pytest.raises(ValueError, match="Schéma invalide"):
            switcher.validate_custom_views('splus_evil')

    def test_raises_when_custom_views_dir_missing(self):
        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=MagicMock(), custom_views_dir=_NO_CUSTOM_VIEWS)

        with pytest.raises(FileNotFoundError, match="introuvable"):
            switcher.validate_custom_views('splus_blue')

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_successful_file_is_rolled_back_not_committed(self, mock_create_hook, tmp_path):
        """Même un fichier valide ne doit jamais être committé en dry-run."""
        sql_file = tmp_path / "01_good.sql"
        sql_file.write_text(
            "DROP VIEW IF EXISTS splus.v_good;\n"
            "CREATE VIEW splus.v_good AS SELECT id FROM {target_schema}.csks;",
            encoding="utf-8",
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.return_value = [('csks',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.validate_custom_views('splus_green')

        assert result["ok"] == 1
        assert result["ko"] == 0
        assert mock_cursor.execute.call_count == 1
        assert mock_conn.commit.call_count == 0
        assert mock_conn.rollback.call_count == 1

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_view_of_view_rejected_without_executing(self, mock_create_hook, tmp_path):
        """La règle 'pas de vue-de-vue' est détectée en dry-run, sans exécuter le fichier."""
        bad_file = tmp_path / "01_bad.sql"
        bad_file.write_text(
            "DROP VIEW IF EXISTS splus.v_bad;\n"
            "CREATE VIEW splus.v_bad AS SELECT * FROM splus.csks;",
            encoding="utf-8",
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        # 'csks' est une table du schéma cible -> vue gérée par le switch
        mock_postgres_hook.get_records.return_value = [('csks',)]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.validate_custom_views('splus_green')

        assert result["ko"] == 1
        assert "vue-de-vue" in result["files_failed"][0]["error"]
        assert mock_cursor.execute.call_count == 0


class TestViewSwitcherVerifyScope:
    """Tests pour les branches 'hors périmètre' et 'exclue' de verify_views_point_to."""

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_view_outside_managed_scope_is_ignored(self, mock_create_hook):
        mock_postgres_hook = MagicMock()
        # Vue retournée par information_schema.views : 'login' (hors périmètre), 'csks' (dans le périmètre)
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],  # _get_managed_view_names -> list_tables
            [('login', 'SELECT * FROM splus_blue.login'), ('csks', 'SELECT * FROM splus_blue.csks')],
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        result = switcher.verify_views_point_to('splus_blue')

        assert result is True

    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_previously_failed_custom_view_is_excluded(self, mock_create_hook):
        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],  # périmètre géré
            [('csks', 'SELECT * FROM splus_green.csks')],  # vue csks pointe vers le MAUVAIS schéma
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        switcher._failed_custom_views = {'csks'}  # exclue car échec connu (best-effort)

        result = switcher.verify_views_point_to('splus_blue')

        assert result is True  # sinon ce serait False (mauvais schéma)


class TestViewSwitcherCustomViewFailureTracking:
    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_failed_custom_view_name_is_tracked(self, mock_create_hook, tmp_path):
        """Une vue custom qui échoue à l'exécution (pas au contrôle vue-de-vue) est
        tout de même identifiée par nom pour être exclue de verify_views_point_to."""
        sql_file = tmp_path / "01_custom.sql"
        sql_file.write_text(
            "CREATE VIEW splus.custom_v AS SELECT id FROM {target_schema}.csks;",
            encoding="utf-8",
        )

        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = [None, None, Exception("permission denied")]
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.side_effect = [
            [('csks',)],
            [('csks', 'bukrs')],
            [('csks',)],  # périmètre géré (list_tables, appelé par _get_managed_view_names)
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=tmp_path)
        result = switcher.switch_views_to_schema('splus_green')

        assert result is True
        assert 'custom_v' in switcher._failed_custom_views


class TestViewSwitcherGetAllViewColumnsEmpty:
    def test_empty_table_list_returns_empty_dict(self):
        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(postgres_hook=MagicMock())

        assert switcher._get_all_view_columns([], 'splus_blue') == {}


class TestViewSwitcherMissingColumnsWarning:
    @patch('common.application.bluegreen.view_switcher.create_postgres_hook')
    def test_logs_warning_when_one_table_has_no_columns(self, mock_create_hook):
        """Une table du switch sans colonnes retournées -> fallback SELECT * avec warning,
        les autres tables ne sont pas affectées."""
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        mock_postgres_hook = MagicMock()
        mock_postgres_hook.get_conn.return_value = mock_conn
        mock_postgres_hook.get_records.side_effect = [
            [('csks',), ('empty_table',)],
            [('csks', 'bukrs')],  # 'empty_table' absente -> columns_dict.get() -> []
        ]
        mock_create_hook.return_value = mock_postgres_hook

        from common.application.bluegreen.view_switcher import ViewSwitcher

        switcher = ViewSwitcher(custom_views_dir=_NO_CUSTOM_VIEWS)
        result = switcher.switch_views_to_schema('splus_green')

        assert result is True
        assert mock_cursor.execute.call_count == 4  # 2 tables x (DROP + CREATE)
