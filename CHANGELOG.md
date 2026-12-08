# Changelog

Format basé sur [Keep a Changelog](https://keepachangelog.com/fr/1.0.0/).

## [1.0.3] - 2026-10-20

17 commits en avance sur `comunity/community`.

### Added

- DAG utilitaire `amue_table_manage` : retrait, activation/désactivation, purge (`amue_tables_to_purge`) et configuration avancée (clé primaire, delta, requête ECC) d'une table suivie, depuis l'UI Airflow.
- DAG utilitaire `amue_status_report` : rapport par email de l'état système (schéma actif, import en cours, dernier succès), en lecture seule.
- Sujets d'email configurables par variable Airflow pour les 8 types de notification AMUE/ECC.
- Couleurs d'email configurables par variable Airflow (`mail_color_{error,success,sync,rollback,warning}`), partagées AMUE/ECC.
- Templates de mail migrés vers Jinja2, avec autoescape activé par défaut.
- `is_safe_identifier()` ajoutée à `identifier_qualifier.py` : validation partagée des identifiants (table/colonne/PK) avant interpolation dans du DDL, utilisée par `AMUETableManager` et `ECCDataImporter`.
- `./manage.sh validate-custom-views` : compile chaque vue custom (`scripts/sql/custom_views/*.sql`) contre le schéma actif sans rien appliquer (dry-run), via `ViewSwitcher.validate_custom_views()` — détecte la règle "pas de vue-de-vue" et les erreurs SQL réelles avant de déclencher `amue_refresh_views`.
- DAG utilitaire `amue_validate_views` : même validation (dry-run) que `./manage.sh validate-custom-views`, avec listing en log de chaque vue en échec et sa raison, puis rapport récapitulatif par email via la nouvelle variable Airflow `amue_validate_views_recipients` (distincte de `amue_report_recipients`, exposée aussi dans le formulaire `amue_settings`).

### Changed

- `TableConfigManager` étendu : `remove_table`, `set_enabled`, `save_advanced_config`.
- `AirflowVariableManager.get_or_refresh_json()` remplace la logique de cache dupliquée dans `amue_table_discovery` et `amue_table_manage`.
- Les DAGs de correction AMUE/ECC utilisent `TableConfigManager` au lieu de requêtes SQL directes sur `splus_admin.amue_tables`.
- Bornes de validation centralisées dans `AMUEConfig.*_BOUNDS`, utilisées par les validateurs et par le formulaire `amue_settings`.
- Rollback blue/green déplacé des callbacks email vers `amue.infrastructure.bluegreen_callbacks`.
- Formatage de date centralisé dans `base_notifier._format_date()`.
- `manage.sh` et les scripts qu'il invoque (`scripts/install/*.sh`, `scripts/manage/*.sh`) : voir la section Fixed.
- `TableConfigManager` déplacé de `plugins/amue/application/` vers `plugins/common/application/` : il sert AMUE et ECC (`splus_admin.amue_tables` porte les deux sources) et était le seul import croisé `ecc → amue` du dépôt. Déplacement mécanique (imports, `@patch` des tests, tests déplacés dans `tests/common/application/`).
- `ECCDataImporter` utilise désormais `is_safe_identifier()` partagée au lieu d'une regex dupliquée localement.
- `enrich_context_with_failed_tasks()` retourne désormais un rapport (`{}` si rien à enrichir, sinon `error_message`/`error_type`/`failed_tasks`) en plus d'enrichir `context` en place : `send_failure_notification` (AMUE) et `send_ecc_failure_notification` (ECC) utilisent ce rapport plutôt que le contexte brut pour `notify_error`.
- `send_failure_notification`/`send_ecc_failure_notification`/`dag_failure_rollback` : paramètre typé `Context` (Task SDK) au lieu de `Dict[str, Any]`.
- `import_ecc_data` : ajout de `retries=2, retry_delay=30s` (alignement sur le comportement déjà en place côté AMUE).
- Hash de structure (`compute_structure_hash_with_pk`) : algorithme aligné sur `md5` (était `sha256`). ⚠️ Invalide les `fingerprint_API`/`fingerprint_local` déjà stockés dans `splus_admin.amue_tables` : au premier `amue_table_setup` après mise à jour, toutes les tables suivies apparaîtront comme ayant changé de structure (statut `blocked`) jusqu'à confirmation manuelle.
- Migration de plusieurs imports dépréciés vers leurs équivalents Task SDK : `airflow.exceptions.AirflowFailException` → `airflow.sdk.exceptions.AirflowFailException` (AMUE `import_data`), `airflow.exceptions.AirflowSkipException` → `airflow.sdk.exceptions.AirflowSkipException` (`restore_inactive`).

### Fixed

#### Formulaire et validation

- `amue_pre_import_dags` / `amue_post_import_dags` rejette les `dag_id` inconnus à la soumission du formulaire.
- `var-set` valide la configuration AMUE avant écriture, avec restauration de l'ancienne valeur en cas de rejet.
- `amue_tables_to_purge` et les avertissements sur `schedule=None` ajoutés au formulaire `amue_settings`.
- `smtp_username` et `smtp_password` ajoutées au formulaire `amue_settings` et à `config/airflow_variables.json`.

#### Notifications et vues

- `amue_table_discovery` notifie désormais les noms de table inconnus soumis dans le formulaire.
- Les vues custom référençant `splus.*` sont rejetées à l'exécution par `amue_refresh_views`, pas uniquement par le script de validation bash.

#### Configuration et connexions

- `config-validate` vérifie l'ensemble des connexions déclarées dans `config/airflow_connections.json`, au lieu de deux connexions codées en dur.
- Connexion ECC renommée `ecc_data` dans l'installation et la documentation, pour correspondre au nom attendu par le code.

#### `manage.sh` : échecs sous `set -e` / `pipefail`

- `errtrace` activé : le trap `ERR` ne se déclenchait pas pour les échecs survenant dans une fonction `cmd_*`.
- `start`, `stop`, `setup-bluegreen`, `var-get`, `var-set` : affectations et commandes déplacées dans la condition du `if` pour fonctionner sous `set -e`.
- `config-validate` : le `grep` sur `.env` levait une erreur quand la variable recherchée était absente.
- `cleanup-logs` : `find` échouait si le dossier `logs/` n'existait pas.
- Correction du traitement de `.env.example` en CRLF, qui faussait la comparaison avec `.env`.
- Le trap `ERR` générique exclut désormais `return`, pour ne plus se déclencher en double sur un retour d'erreur déjà géré.
- Correction équivalente dans `scripts/lib/docker.sh` et `scripts/manage/quick_fix.sh` (`((VAR++))` remplacé par `((VAR+=1))`, retour d'erreur sur appel non conditionnel) et dans `scripts/manage/diagnose.sh` (filtre `docker-compose ps --filter name=` invalide).

#### Environnement hôte (Windows / Git Bash)

- Ajout du wrapper `_host_python` (bascule `python3` → `python`) pour les hôtes sans `python3` dans le `PATH`, utilisé par `manage.sh`, `diagnose.sh` et `auto_fix.sh`.
- `pg_client.py` : correction d'un `UnicodeEncodeError` dû à l'encodage de la console Windows.
- `_host_python` filtre les retours chariot résiduels produits par `python.exe` en sortie de pipe.
- Ajout d'un repli sur `_host_python` pour les hôtes sans `jq` dans le `PATH` (`config-validate`, `conn-export`, `var-export`, `diagnose.sh`).
- `MSYS_NO_PATHCONV=1` exporté globalement pour empêcher la traduction des chemins `/opt/airflow/...` en chemins Windows.

#### Bugs applicatifs et compatibilité CLI Airflow 3.x

- `AirflowVariableManager.get()` (`plugins/common`) : correction d'un cas où le SDK Airflow renvoyait une valeur par défaut sans exception hors contexte de tâche, masquant la valeur réelle.
- `conn-test` : correction de la résolution de connexion (`BaseHook.get_connection()` / `PostgresHook`) et d'une exception non propagée qui faisait toujours rapporter un succès.
- `failed` et `task-logs` : remplacement de sous-commandes CLI inexistantes par une requête SQL directe et par une lecture des fichiers de logs.
- `lint` : correction de la résolution de `pip`, remplacé par `python -m pip`.
- `export` (configuration) : correction du chemin de sortie (résolu côté conteneur au lieu de l'hôte) et de l'extension de fichier pour l'export des connexions.

#### Bruit de sortie

- Suppression des avertissements de dépréciation structlog de la sortie de toutes les commandes `manage.sh` et des 7 scripts externes invoqués (`setup_airflow_config.sh`, `quick_setup.sh`, `fix_config.sh`, `auto_fix.sh`, `quick_fix.sh`, `diagnose.sh`, `test_email.sh`), via `AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR`.

#### Intégrité des données (DDL et purge)

- `AMUETableManager._build_create_table_sql` générait `DROP TABLE IF EXISTS … CASCADE` avant le `CREATE` : une table créée entre le contrôle d'existence et l'exécution était détruite. Remplacé par `CREATE TABLE IF NOT EXISTS` (aucune suppression dans le DDL).
- `import_data` (AMUE) : la purge `TRUNCATE TABLE {schema}.{table}` était construite en f-string non échappée et exécutée via `hook.run()`. Passe désormais par `psycopg2.sql.Identifier` + exécution via curseur explicite dans une transaction dédiée (incident réel : `hook.run()` traite tout argument non-`str` comme une liste de statements et n'exécutait que le premier fragment d'un `Composed`, d'où `syntax error at end of input`).
- `DuplicateDetector` comparait les clés primaires après `strip()` alors que PostgreSQL les compare exactement : sur un `varchar`, `'X'` et `'X '` sont deux valeurs distinctes, et les fusionner produisait un faux doublon bloquant l'import (`AMUEDataError`). Cas réel : `ust12`, où l'API renvoie `von = 'SVRS_GET_VERSION_ENHC_40'` et `'SVRS_GET_VERSION_ENHC_40 '`. Comparaison désormais sur les valeurs brutes (AMUE et ECC, module commun). `docs/OPERATIONS.md` §5.5 documente le cas.

#### Notifications, vues et observabilité (suite)

- Vues custom (`refresh_custom_views`) : la règle anti-vue-de-vue interdisait toute lecture `FROM`/`JOIN splus.<n'importe quoi>`, y compris une table réelle hors blue/green (ex. `splus.login`). Restreinte aux seules vues effectivement gérées par le switch blue/green (nom de table du schéma cible recréé en vue dans `splus`).
- `TableNotFoundError` ne dépend plus de `airflow.exceptions.AirflowException` (violation de la séparation domain/infrastructure) ; hérite désormais de `AMUESchemaError`.
- ECC `select_tables` : `correlation_id` n'était pas propagé (contrairement à AMUE `init_bluegreen`/`import_data`), ce qui cassait la corrélation des logs pour la première tâche du DAG ECC.

#### API AMUE

- `AMUEAPIHook._call_api_with_retry` : après renouvellement du token OAuth sur une erreur 401, le retry ne se déclenchait jamais — l'exception levée pour forcer une nouvelle tentative était catégorisée `CLIENT_ERROR` par le service de retry (`max_retries=0`). Un seul nouvel essai est désormais effectué avec le token renouvelé ; un 401 qui persiste malgré le renouvellement (identifiants invalides, pas juste expirés) échoue toujours immédiatement, sans boucle.

#### Outils de développement

- `scripts/dev/demo_failures.sh` : utilisait encore la variable Airflow `amue_tables_to_import` (remplacée par `splus_admin.amue_tables`/`TableConfigManager`) pour la démo 1 et la restauration. Passe désormais par `./manage.sh add-table`/`remove-table`.

### Removed

- `config/log_config.py` : jamais chargé (`logging_config_class` vide dans `airflow.cfg`, fichier absent de `docker-compose.yml`), donc sans effet. `CorrelationIdFilter` reste disponible dans `plugins/common/infrastructure/observability/logging_context.py` pour un branchement explicite.
- `./manage.sh update [tag]` : la commande automatisée (9 étapes, confirmation interactive, reprise `--resume`) est supprimée, ainsi que ses fonctions internes (`_resolve_github_release`, `_sync_variables`, `_update_write_marker`, `_update_fail`). Ses deux prompts lisaient `/dev/tty`, ce qui la rend impossible à auditer ou à exécuter dans un environnement non interactif (CI, agent). La mise à jour se fait désormais via la procédure manuelle, étape par étape, documentée dans `docs/UPGRADE.md` — les sous-commandes qu'elle enchaînait (`db-backup`, `config-backup`, `stop`, `build`, `start`, `db-migrate`, `health`, `verify`) restent toutes disponibles individuellement. `_configure_api_source` (commande `api-source`) est conservée, elle est indépendante de `update`. La section `GITHUB_TOKEN` de `.env.example`, déjà sans effet réel, est retirée au passage.
