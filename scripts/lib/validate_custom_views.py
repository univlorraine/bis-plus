#!/usr/bin/env python3
"""
Valide les vues custom (scripts/sql/custom_views/*.sql) sans les appliquer.

Exécuté DANS le conteneur airflow-apiserver (accès direct aux plugins et à la
connexion Airflow postgres_data), via `./manage.sh validate-custom-views`.

Réutilise ViewSwitcher.validate_custom_views() — même règle "pas de vue-de-vue"
et même exécution SQL réelle que le switch blue/green en production, mais en
dry-run (rollback systématique, jamais de commit) : une seule source de vérité,
pas de regex dupliquée ici.
"""
import sys

sys.path.insert(0, '/opt/airflow/plugins')

from common.application.admin_state_manager import AdminStateManager  # noqa: E402
from common.application.bluegreen.view_switcher import ViewSwitcher  # noqa: E402
from common.infrastructure.database.hooks import create_postgres_hook  # noqa: E402


def main() -> int:
    hook = create_postgres_hook()

    active_schema = AdminStateManager(hook).get_bluegreen_state().last_import_schema
    if not active_schema:
        print(
            "Aucun schéma actif dans splus_admin.amue_state — lancez d'abord un import "
            "(amue_multi_table_import) avant de valider les vues custom.",
            file=sys.stderr,
        )
        return 1
    target_schema = f"splus_{active_schema}"

    switcher = ViewSwitcher(postgres_hook=hook)
    if not switcher.custom_views_dir.exists():
        print(f"Aucun répertoire de vues custom : {switcher.custom_views_dir}")
        return 0

    print(f"Validation des vues custom contre {target_schema} (dry-run, rien n'est appliqué)...\n")

    try:
        result = switcher.validate_custom_views(target_schema)
    except FileNotFoundError as e:
        print(str(e), file=sys.stderr)
        return 1

    if result["ok"] == 0 and result["ko"] == 0:
        print("Aucun fichier .sql dans custom_views/")
        return 0

    for filename in result["files_processed"]:
        print(f"  OK   {filename}")
    for failure in result["files_failed"]:
        print(f"  KO   {failure['filename']}: {failure['error']}")

    print(f"\n{result['ok']} OK, {result['ko']} en échec")
    return 1 if result["ko"] else 0


if __name__ == "__main__":
    sys.exit(main())
