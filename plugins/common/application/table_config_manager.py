"""
Layer: application

Gestionnaire de configuration des tables suivies (AMUE et ECC) en base de données.

================================================================================
RÔLE DU MODULE
================================================================================

Source unique de la configuration des tables suivies (AMUE et ECC), stockée dans
la table : splus_admin.amue_tables

Colonnes gérées :
    - table_name      : Nom de la table (PK)
    - enabled         : Table active ou non
    - primary_key     : Clés primaires pour UPSERT (CSV)
    - delta           : Colonne de date pour import différentiel
    - fingerprint_api : Hash structure originale API + PKs API
    - fingerprint_local  : Hash structure transformée PG + PKs config
    - setup_status    : État du setup (pending / ready / blocked)
    - updated_at      : Timestamp de dernière modification

================================================================================
"""
import logging
from typing import Dict, List, Optional

from psycopg2.extras import execute_values

from common.infrastructure.database.hooks import create_postgres_hook

logger = logging.getLogger(__name__)

_TABLE = "splus_admin.amue_tables"

# SQL pré-compilé à l'initialisation du module — les identifiants sont des
# constantes, pas des entrées utilisateur.
_SQL_SELECT_ALL = (
    f"SELECT table_name, enabled, primary_key, delta, "
    f"fingerprint_api, fingerprint_local, setup_status, ecc_query "
    f"FROM {_TABLE} ORDER BY table_name"
)
_SQL_SELECT_ONE = (
    f"SELECT table_name, enabled, primary_key, delta, "
    f"fingerprint_api, fingerprint_local, setup_status, ecc_query "
    f"FROM {_TABLE} WHERE table_name = %s"
)
_SQL_DELETE = f"DELETE FROM {_TABLE} WHERE table_name = %s RETURNING table_name"
_SQL_SET_ENABLED = f"UPDATE {_TABLE} SET enabled = %s, updated_at = NOW() WHERE table_name = %s RETURNING table_name"
_SQL_BATCH_UPDATE = (
    f"UPDATE {_TABLE} AS t\n"
    f"    SET fingerprint_api = v.fp_api,\n"
    f"        fingerprint_local  = v.fp_local,\n"
    f"        primary_key     = v.pk,\n"
    f"        updated_at      = NOW()\n"
    f"    FROM (VALUES %s) AS v(fp_api, fp_local, pk, tname)\n"
    f"    WHERE t.table_name = v.tname"
)
_SQL_SAVE_PKS = (
    f"UPDATE {_TABLE} SET primary_key = %s, updated_at = NOW() "
    f"WHERE table_name = %s"
)
_SQL_RESET_META = (
    f"UPDATE {_TABLE}\n"
    f"    SET fingerprint_api = '',\n"
    f"        fingerprint_local  = '',\n"
    f"        updated_at      = NOW()\n"
    f"    WHERE table_name = %s"
)
_SQL_SAVE_SETUP = (
    f"UPDATE {_TABLE}\n"
    f"    SET fingerprint_api = %s,\n"
    f"        fingerprint_local  = %s,\n"
    f"        primary_key     = %s,\n"
    f"        setup_status    = 'ready',\n"
    f"        updated_at      = NOW()\n"
    f"    WHERE table_name = %s"
)
_SQL_SET_STATUS = (
    f"UPDATE {_TABLE} SET setup_status = %s, updated_at = NOW() "
    f"WHERE table_name = %s"
)


class TableConfigManager:
    """
    Accès à la configuration des tables stockée dans splus_admin.amue_tables.

    Format de retour :
        {
            'table_name':      str,
            'enable':          bool,  # enabled
            'primary_key':     str,   # primary_key
            'delta':           str,   # delta
            'fingerprint_API': str,   # fingerprint_api
            'fingerprint_local':  str,   # fingerprint_local
            'setup_status':    str,   # setup_status (pending/ready/blocked)
        }

    Example:
        >>> mgr = TableConfigManager()
        >>> tables = mgr.get_tables_config()
        >>> mgr.save_primary_keys('CSKS', 'BUKRS,KOSTL')
    """

    def __init__(self, postgres_hook=None):
        self._hook = postgres_hook or create_postgres_hook(schema='public')

    # =========================================================================
    # LECTURE
    # =========================================================================

    def get_tables_config(self) -> List[Dict]:
        """
        Retourne toutes les tables — format dict rétro-compatible avec l'ancien JSON.

        Returns:
            Liste de dicts avec les clés : name, enable, primary_key, delta,
            fingerprint_API, fingerprint_local

        Raises:
            Exception: Si la requête SQL échoue (pour déclencher le retry du caller)
        """
        try:
            rows = self._hook.get_records(_SQL_SELECT_ALL)
            result = [self._row_to_dict(row) for row in (rows or [])]
            logger.info(f"[TABLE_CONFIG] {len(result)} tables chargées depuis la BDD")
            return result
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur chargement config tables: {e}")
            raise

    def get_table_metadata(self, table_name: str) -> Optional[Dict]:
        """
        Config d'une seule table ou None si non trouvée.

        Args:
            table_name: Nom de la table (insensible à la casse)

        Returns:
            Dict avec les clés de get_tables_config(), ou None
        """
        try:
            row = self._hook.get_first(
                _SQL_SELECT_ONE,
                parameters=(table_name.upper(),)
            )
            if not row:
                logger.warning(f"[TABLE_CONFIG] Table {table_name} non trouvée en BDD")
                return None
            return self._row_to_dict(row)
        except Exception as e:
            logger.warning(f"[TABLE_CONFIG] Erreur lecture {table_name}: {e}")
            return None

    # =========================================================================
    # ÉCRITURE
    # =========================================================================

    def save_tables_config(self, tables: List[Dict]) -> None:
        """
        UPDATE batch des métadonnées (fingerprints, primary_key) en une seule requête.

        Args:
            tables: Liste de dicts au format get_tables_config()

        Raises:
            Exception: Si l'UPDATE échoue (pour déclencher le retry du caller)
        """
        rows = [
            (
                table.get('fingerprint_API', ''),
                table.get('fingerprint_local', ''),
                table.get('primary_key', ''),
                table.get('table_name', '').upper(),
            )
            for table in tables
            if table.get('table_name', '').strip()
        ]
        if not rows:
            logger.info("[TABLE_CONFIG] Aucune table à sauvegarder")
            return
        try:
            conn = self._hook.get_conn()
            cursor = conn.cursor()
            try:
                execute_values(
                    cursor,
                    _SQL_BATCH_UPDATE,
                    rows,
                    template="(%s, %s, %s, %s)",
                )
                conn.commit()
            finally:
                cursor.close()
            logger.info(f"[TABLE_CONFIG] {len(rows)} table(s) sauvegardée(s) (batch)")
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur sauvegarde batch: {e}")
            raise

    def save_primary_keys(self, table_name: str, primary_keys: str) -> None:
        """
        UPDATE primary_key pour une seule table.

        Args:
            table_name: Nom de la table
            primary_keys: Clés primaires séparées par virgules
        """
        try:
            self._hook.run(
                _SQL_SAVE_PKS,
                parameters=(primary_keys, table_name.upper())
            )
            logger.info(f"[TABLE_CONFIG] PKs sauvegardées pour {table_name}: {primary_keys}")
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur sauvegarde PKs {table_name}: {e}")

    def register_tables(self, table_names: List[str], enabled: bool = True) -> List[str]:
        """
        Enregistre de nouvelles tables dans splus_admin.amue_tables (idempotent).

        Les tables déjà présentes sont ignorées silencieusement (ON CONFLICT
        DO NOTHING) — utilisé par le DAG de découverte pour ajouter les tables
        vues dans le statut API AMUE mais absentes de la config locale.

        Args:
            table_names: Noms de tables à enregistrer
            enabled: Valeur de la colonne enabled pour les nouvelles entrées

        Returns:
            Liste des noms de tables effectivement insérés (hors doublons déjà présents)

        Raises:
            Exception: Si l'INSERT échoue (pour déclencher le retry du caller)
        """
        names = sorted({n.strip().upper() for n in table_names if n and n.strip()})
        if not names:
            return []

        existing = {t['table_name'] for t in self.get_tables_config()}
        to_insert = [n for n in names if n not in existing]
        if not to_insert:
            logger.info("[TABLE_CONFIG] Aucune nouvelle table à enregistrer")
            return []

        try:
            conn = self._hook.get_conn()
            cursor = conn.cursor()
            try:
                execute_values(
                    cursor,
                    f"INSERT INTO {_TABLE} (table_name, enabled) VALUES %s "
                    f"ON CONFLICT (table_name) DO NOTHING",
                    [(name, enabled) for name in to_insert],
                    template="(%s, %s)",
                )
                conn.commit()
            finally:
                cursor.close()
            logger.info(f"[TABLE_CONFIG] {len(to_insert)} nouvelle(s) table(s) enregistrée(s): {to_insert}")
            return to_insert
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur enregistrement tables {to_insert}: {e}")
            raise

    def reset_table_metadata(self, table_name: str) -> bool:
        """
        Vide fingerprint_api et fingerprint_local pour une table.

        Utile en cas de changement de structure ou de réimport complet.

        Args:
            table_name: Nom de la table à réinitialiser

        Returns:
            True si succès, False en cas d'erreur
        """
        try:
            self._hook.run(
                _SQL_RESET_META,
                parameters=(table_name.upper(),)
            )
            logger.info(f"[TABLE_CONFIG] Métadonnées réinitialisées pour {table_name}")
            return True
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur réinitialisation {table_name}: {e}")
            return False

    # =========================================================================
    # HELPERS PRIVÉS
    # =========================================================================

    # =========================================================================
    # SETUP (gestion du setup_status et des fingerprints par la DAG setup)
    # =========================================================================

    def save_setup_result(self, table_name: str, fingerprint_api: str,
                          fingerprint_local: str, primary_keys: str) -> None:
        """
        Sauvegarde atomique du résultat du setup pour une table.

        Met à jour fingerprints, primary_key et passe setup_status à 'ready'.

        Args:
            table_name: Nom de la table
            fingerprint_api: Hash structure API
            fingerprint_local: Hash structure PG
            primary_keys: Clés primaires CSV
        """
        try:
            self._hook.run(
                _SQL_SAVE_SETUP,
                parameters=(
                    fingerprint_api,
                    fingerprint_local,
                    primary_keys,
                    table_name.upper(),
                )
            )
            logger.info(f"[TABLE_CONFIG] Setup result sauvegardé pour {table_name} (status=ready)")
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur sauvegarde setup result {table_name}: {e}")
            raise

    def set_setup_status(self, table_name: str, status: str) -> None:
        """
        Met à jour uniquement le setup_status d'une table.

        Args:
            table_name: Nom de la table
            status: Nouveau statut ('pending', 'ready', 'blocked')
        """
        try:
            self._hook.run(
                _SQL_SET_STATUS,
                parameters=(status, table_name.upper())
            )
            logger.info(f"[TABLE_CONFIG] setup_status={status} pour {table_name}")
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur set_setup_status {table_name}: {e}")

    @staticmethod
    def _row_to_dict(row) -> Dict:
        """Convertit une ligne SQL en dict."""
        return {
            'table_name':      row[0],
            'enable':          row[1],
            'primary_key':     row[2] or '',
            'delta':           row[3] or '',
            'fingerprint_API': row[4] or '',
            'fingerprint_local':  row[5] or '',
            'setup_status':    row[6] if len(row) > 6 else 'pending',
            'ecc_query':       row[7] if len(row) > 7 else None,
        }

    # =========================================================================
    # GESTION (retrait, activation, config avancée — DAG amue_table_manage)
    # =========================================================================

    def remove_table(self, table_name: str) -> bool:
        """
        Retire une table de splus_admin.amue_tables (dé-suivi uniquement).

        N'affecte pas les données déjà importées dans splus_blue/splus_green :
        seule la ligne de configuration est supprimée. Pour un DROP physique,
        voir `./manage.sh remove-table --purge-data` (hors périmètre, action
        irréversible qui reste volontairement CLI-only).

        Args:
            table_name: Nom de la table à retirer

        Returns:
            True si une ligne a été supprimée, False si la table n'existait pas
        """
        try:
            row = self._hook.get_first(_SQL_DELETE, parameters=(table_name.upper(),))
            removed = row is not None
            if removed:
                logger.info(f"[TABLE_CONFIG] Table retirée du suivi: {table_name}")
            else:
                logger.warning(f"[TABLE_CONFIG] Table absente, rien à retirer: {table_name}")
            return removed
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur retrait {table_name}: {e}")
            raise

    def set_enabled(self, table_name: str, enabled: bool) -> bool:
        """
        Active ou désactive une table (colonne enabled).

        Args:
            table_name: Nom de la table
            enabled: True pour activer, False pour désactiver

        Returns:
            True si la table existait et a été mise à jour, False sinon
        """
        try:
            row = self._hook.get_first(_SQL_SET_ENABLED, parameters=(enabled, table_name.upper()))
            found = row is not None
            if found:
                logger.info(f"[TABLE_CONFIG] {table_name}: enabled={enabled}")
            else:
                logger.warning(f"[TABLE_CONFIG] Table absente: {table_name}")
            return found
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur set_enabled {table_name}: {e}")
            raise

    def save_advanced_config(
        self,
        table_name: str,
        primary_key: Optional[str] = None,
        delta: Optional[str] = None,
        ecc_query: Optional[str] = None,
    ) -> bool:
        """
        Met à jour primary_key/delta/ecc_query pour une table — seuls les champs
        non None sont modifiés (un champ laissé vide dans le formulaire n'écrase
        pas la valeur existante).

        Args:
            table_name: Nom de la table
            primary_key: Nouvelles clés primaires (CSV) ou None pour ne pas toucher
            delta: Nouvelle colonne delta ou None pour ne pas toucher
            ecc_query: Nouvelle requête Oracle ECC ou None pour ne pas toucher

        Returns:
            True si la table existait et a été mise à jour, False sinon
        """
        sets, params = [], []
        if primary_key is not None:
            sets.append("primary_key = %s")
            params.append(primary_key)
        if delta is not None:
            sets.append("delta = %s")
            params.append(delta)
        if ecc_query is not None:
            sets.append("ecc_query = %s")
            params.append(ecc_query)

        if not sets:
            logger.info(f"[TABLE_CONFIG] Aucun champ à mettre à jour pour {table_name}")
            return self.get_table_metadata(table_name) is not None

        sets.append("updated_at = NOW()")
        sql = f"UPDATE {_TABLE} SET {', '.join(sets)} WHERE table_name = %s RETURNING table_name"
        params.append(table_name.upper())

        try:
            row = self._hook.get_first(sql, parameters=tuple(params))
            found = row is not None
            if found:
                logger.info(f"[TABLE_CONFIG] Config avancée mise à jour pour {table_name}")
            else:
                logger.warning(f"[TABLE_CONFIG] Table absente: {table_name}")
            return found
        except Exception as e:
            logger.error(f"[TABLE_CONFIG] Erreur save_advanced_config {table_name}: {e}")
            raise
