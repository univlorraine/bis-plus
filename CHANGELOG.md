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

### Changed

- `TableConfigManager` étendu : `remove_table`, `set_enabled`, `save_advanced_config`.
- `AirflowVariableManager.get_or_refresh_json()` remplace la logique de cache dupliquée dans `amue_table_discovery` et `amue_table_manage`.
- Les DAGs de correction AMUE/ECC utilisent `TableConfigManager` au lieu de requêtes SQL directes sur `splus_admin.amue_tables`.
- Bornes de validation centralisées dans `AMUEConfig.*_BOUNDS`, utilisées par les validateurs et par le formulaire `amue_settings`.
- Rollback blue/green déplacé des callbacks email vers `amue.infrastructure.bluegreen_callbacks`.
- Formatage de date centralisé dans `base_notifier._format_date()`.
- `manage.sh` et les scripts qu'il invoque (`scripts/install/*.sh`, `scripts/manage/*.sh`) : voir la section Fixed.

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
