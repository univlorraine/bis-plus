# Vues personnalisées (custom views)

Ce répertoire contient les définitions SQL des **vues personnalisées** du schéma `splus`.
Ces vues sont recréées automatiquement à chaque switch blue/green, dans la même transaction
atomique que les vues auto-générées.

## Règle fondamentale : pas de vues-de-vues

Chaque vue custom doit référencer **uniquement `{target_schema}.<table>`** — des tables
réelles dans `splus_blue` ou `splus_green`.

Il est **interdit** de référencer `splus.<vue>` (une vue auto-générée), car cela crée
une vue-sur-une-vue, ce qui rompt l'atomicité du switch.

## Convention

- Le placeholder `{target_schema}` est remplacé à l'exécution par `splus_blue` ou `splus_green`
- Les fichiers sont exécutés dans l'**ordre alphabétique** (déterministe, mais sans importance
  puisqu'il n'y a pas de dépendances entre vues)
- Commencer par `DROP VIEW IF EXISTS splus.<nom>;` puis `CREATE VIEW splus.<nom> AS ...`
- **Ne jamais** inclure de `COMMIT` dans les fichiers (la transaction est gérée par le switcher)

### Pourquoi `DROP`/`CREATE` et pas `CREATE OR REPLACE VIEW`

`CREATE OR REPLACE VIEW` impose que la nouvelle définition garde les mêmes colonnes, dans le même
ordre et avec les mêmes types que l'ancienne (on peut seulement en ajouter à la fin) — contrainte
incompatible avec une vue custom dont le `SELECT` peut changer librement d'une version à l'autre.
`DROP VIEW` + `CREATE VIEW` n'a pas cette limite, mais a un effet de bord : PostgreSQL supprime au
passage tous les `GRANT` accordés **directement sur cette vue** (ex. un accès lecture donné à un
outil de reporting via `GRANT SELECT ON splus.<vue> TO role_readonly`), alors que `CREATE OR
REPLACE VIEW` les aurait conservés. Les `ALTER DEFAULT PRIVILEGES` posés dans
`scripts/sql/init_db.sql` ne compensent pas cette perte : ils ne s'appliquent qu'aux nouveaux objets
créés par le rôle propriétaire pour les rôles qu'ils désignaient au moment de leur déclaration, pas
à un `GRANT` ponctuel ajouté ensuite sur une vue précise. Donc tout `GRANT` direct sur une vue de
`splus.*` ajouté hors de ce mécanisme doit être réappliqué manuellement après chaque switch.

## Exemple correct

```sql
-- example.sql
DROP VIEW IF EXISTS splus.reporting_csks;
CREATE VIEW splus.reporting_csks AS
    SELECT c.bukrs, c.kostl, c.datbi, p.posid
    FROM {target_schema}.csks c
    JOIN {target_schema}.prps p ON c.bukrs = p.bukrs
    WHERE c.datbi > CURRENT_DATE;
```

## Valider un fichier avant de le committer

```bash
./manage.sh validate-custom-views
```

Compile chaque fichier contre le schéma actif, sans rien appliquer (dry-run) :
détecte la règle "pas de vues-de-vues" ci-dessus ainsi que les erreurs SQL réelles
(table/colonne manquante, syntaxe).

## Anti-pattern à éviter

```sql
-- MAUVAIS : référence splus.csks qui est une vue auto-générée
CREATE VIEW splus.bad_view AS
    SELECT * FROM splus.csks;  -- vue-de-vue
```
