# Migration 1.0.2 → 1.0.3

Ce document liste les **manipulations manuelles spécifiques** à effectuer
lors de la montée de version 1.0.2 → 1.0.3, en plus de la mise à jour du
code et de l'image Docker.

Lire entièrement avant de commencer : l'étape 1 doit être faite **avant**
de redémarrer les services avec le nouveau code/le premier `amue_table_setup`
de la nouvelle version, pas après.

## Résumé

| Action                                                              | Obligatoire ? |
|-----------------------------------------------------------------------|---------------|
| [1. Réinitialiser les fingerprints avant le premier `amue_table_setup`](#1-réinitialiser-les-fingerprints-avant-le-premier-amue_table_setup) | **Oui** — sinon toutes les tables passent `blocked` |
| [2. Renommer la connexion ECC `oracle_data` → `ecc_data`](#2-renommer-la-connexion-ecc-oracle_data--ecc_data) | Oui, **si ECC est utilisé** |
| [3. Nouvelles variables Airflow (optionnel)](#3-nouvelles-variables-airflow-optionnel) | Non — valeurs par défaut sûres |
| [4. `config/log_config.py` supprimé](#4-configlog_configpy-supprimé) | Non — fichier déjà sans effet |

---

## 1. Réinitialiser les fingerprints avant le premier `amue_table_setup`

### Pourquoi

L'algorithme de hash de structure (`compute_structure_hash_with_pk`) passe
de `sha256` à `md5`. Les `fingerprint_api`/`fingerprint_local` déjà stockés
dans `splus_admin.amue_tables` ont été calculés avec l'ancien algorithme :
ils ne correspondront **jamais** aux nouveaux hash calculés en 1.0.3, même
si la structure réelle des tables n'a pas changé.

Sans action, le premier `amue_table_setup` lancé après la mise à jour verra
**toutes** les tables suivies comme ayant "changé de structure" et les
passera en `setup_status = 'blocked'` — ce qui bloque `amue_multi_table_import`
en entier (`check_setup_status` échoue dès qu'une table n'est pas `ready`).

### Comment

`table_setup_orchestrator.py` traite une table dont les deux fingerprints
stockés sont vides comme une **table neuve** (pas comme un changement de
structure) — c'est le même mécanisme que la procédure documentée en
[OPERATIONS.md §5.2, option A](OPERATIONS.md#52-une-table-reste-pending-ou-passe-blocked),
appliqué ici à toutes les tables d'un coup plutôt qu'à une seule.

**Avant** de lancer `amue_table_setup` sur la nouvelle version :

```bash
./manage.sh db-shell
```

```sql
UPDATE splus_admin.amue_tables
   SET fingerprint_api   = '',
       fingerprint_local = '',
       updated_at        = NOW();
```

Puis lancez le setup normalement :

```bash
./manage.sh trigger amue_table_setup
```

**Vérification** — aucune table ne doit rester `blocked` :

```sql
SELECT count(*) FROM splus_admin.amue_tables WHERE setup_status = 'blocked';
-- doit renvoyer 0
```

> Ce reset ne touche ni les données importées ni `primary_key`/`delta` :
> seuls les deux fingerprints sont vidés, pour forcer un recalcul propre.
> Il ne contourne pas la détection de changement réel : un vrai changement
> de structure survenu en même temps que cette mise à jour ne sera détecté
> qu'au *prochain* changement après ce reset (cas limite acceptable, le
> schéma source ne change pas à chaque déploiement applicatif).

### Si vous avez oublié cette étape

Pas de risque pour les données (aucun import n'a lieu tant que les tables
sont `blocked`). Il suffit d'exécuter le `UPDATE` ci-dessus après coup, puis
de relancer `amue_table_setup`.

### Rollback vers 1.0.2

Si vous revenez au code 1.0.2 (`sha256`) après avoir laissé 1.0.3 recalculer
des fingerprints en `md5`, le même symptôme réapparaît en sens inverse
(toutes les tables `blocked` sous l'ancien code). Appliquez le même `UPDATE`
après le rollback, avant de relancer `amue_table_setup`.

---

## 2. Renommer la connexion ECC `oracle_data` → `ecc_data`

### Pourquoi

Le `conn_id` attendu par le code (`ECCSourceHook`, `ECCConfig.ECC_CONN_ID`)
a toujours été `ecc_data` ; c'est l'installation/documentation qui créait
la connexion sous le nom `oracle_data`. Corrigé en 1.0.3 : si vous utilisez
ECC avec une connexion nommée `oracle_data`, le code ne la trouvera plus
sous ce nom.

**Ignorez cette étape si vous n'utilisez pas ECC** (`ecc_multi_table_import`
jamais déclenché / pas de connexion Oracle configurée).

### Comment

```bash
# Noter les paramètres de la connexion existante
docker compose exec airflow-apiserver airflow connections get oracle_data

# Recréer sous le bon nom (adapter host/schema/port aux valeurs notées ci-dessus)
docker compose exec airflow-apiserver airflow connections add 'ecc_data' \
    --conn-type 'odbc' \
    --conn-host '<host-noté>' \
    --conn-schema '<schema-noté>' \
    --conn-port '<port-noté>'

# Supprimer l'ancienne
docker compose exec airflow-apiserver airflow connections delete oracle_data
```

**Vérification** :

```bash
./manage.sh conn-test ecc_data
```

---

## 3. Nouvelles variables Airflow (optionnel)

La commande `airflow variables import config/airflow_variables.json` importe
les nouvelles variables sans écraser vos valeurs existantes — aucune action
requise pour que le système reste fonctionnel. À renseigner si vous voulez
activer les fonctionnalités correspondantes :

| Variable                          | Pour quoi                                                                  |
|------------------------------------|-----------------------------------------------------------------------------|
| `amue_validate_views_recipients`   | Destinataires du rapport email du nouveau DAG `amue_validate_views` (dry-run des vues custom). Vide = DAG utilisable mais sans envoi d'email. |
| `smtp_username` / `smtp_password`  | Authentification SMTP, si votre serveur mail en a besoin (MailHog en dev n'en a pas besoin). |

```bash
./manage.sh var-set amue_validate_views_recipients "alice@univ.fr,bob@univ.fr"
```

---

## 4. `config/log_config.py` supprimé

Ce fichier n'était chargé par aucune configuration (`logging_config_class`
vide dans `airflow.cfg`) : sa suppression n'a aucun effet observable.
Aucune action requise. Si vous l'aviez personnalisé localement, le
comportement équivalent (`CorrelationIdFilter`) reste disponible dans
`plugins/common/infrastructure/observability/logging_context.py`.
