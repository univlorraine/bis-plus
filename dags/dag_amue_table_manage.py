"""
DAG de gestion des tables AMUE déjà suivies

================================================================================
RÔLE
================================================================================

Avant ce DAG, retirer/désactiver/purger une table ou éditer sa config avancée
(PK composite, colonne delta, requête ECC/Oracle) nécessitait `./manage.sh`
en ligne de commande (accès shell/Docker). Ce DAG couvre les mêmes actions
sur une table déjà suivie, via le formulaire Airflow (UI uniquement) — même
principe que `amue_settings`.

Ne couvre PAS l'ajout d'une table simple exposée par l'API AMUE : c'est le
rôle de `amue_table_discovery`. Ne couvre pas non plus le DROP physique des
données (`./manage.sh remove-table --purge-data`, irréversible) : « remove »
ici ne fait que dé-suivre la table dans splus_admin.amue_tables, les données
déjà importées dans splus_blue/splus_green restent intactes.

================================================================================
ACTIONS
================================================================================

    remove     : retire la table de splus_admin.amue_tables (dé-suivi seul)
    enable     : active la table (colonne enabled)
    disable    : désactive la table
    purge_on   : ajoute la table à la variable amue_tables_to_purge
    purge_off  : retire la table de amue_tables_to_purge
    configure  : met à jour primary_key / delta / ecc_query (une table à la fois)

'remove' exige 'confirm_table_name' identique au nom de la table choisie —
aucune autre action n'exige de confirmation (toutes réversibles en re-
déclenchant le DAG avec l'action inverse ou les anciennes valeurs).

================================================================================
WORKFLOW
================================================================================

    apply_table_action()
        ↓
    send_table_manage_report(result)

================================================================================
DÉCLENCHEMENT
================================================================================

Ce DAG est manuel uniquement (schedule=None).
Déclencher via l'interface Airflow ('Trigger DAG w/ config') ou :
    airflow dags trigger amue_table_manage --conf '{"table": "...", "action": "..."}'

================================================================================
"""
import logging

from airflow.sdk import Param, dag

from amue.infrastructure.notifications import send_failure_notification
from amue.tasks.table_manage_dag import apply_table_action, send_table_manage_report
from common.dags import DEFAULT_START_DATE, standard_default_args
from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr

_log = logging.getLogger(__name__)

_KNOWN_TABLES_VARIABLE = 'amue_known_tables_cache'


def _cached_table_choices() -> list:
    """Dernier relevé connu (Variable écrite ci-dessous), pour le repli si la BDD est indisponible."""
    try:
        import json
        raw = VarMgr.get(_KNOWN_TABLES_VARIABLE, default=None)
        return json.loads(raw) if raw else []
    except Exception as exc:
        _log.warning(
            f"[TABLE_MANAGE] Lecture Variable '{_KNOWN_TABLES_VARIABLE}' impossible au parsing: "
            f"{type(exc).__name__}: {exc}"
        )
        return []


def _table_choices() -> list:
    """
    Tables actuellement suivies dans splus_admin.amue_tables — alimente le
    dropdown du Param 'table'.

    Interroge la BDD directement au parsing du DAG (même principe que
    amue_table_discovery pour son propre dropdown), protégé par try/except +
    repli sur le dernier relevé connu : si la BDD est indisponible au moment
    du parsing, celui-ci ne doit jamais échouer. Le nombre de tables évolue
    au fil du temps (ajouts/retraits), donc cette liste n'est jamais figée
    en dur dans le code.
    """
    try:
        import json
        from amue.application.table_config_manager import TableConfigManager

        names = sorted(t['table_name'] for t in TableConfigManager().get_tables_config())
        VarMgr.set(_KNOWN_TABLES_VARIABLE, json.dumps(names))
        return names
    except Exception as exc:
        _log.warning(
            f"[TABLE_MANAGE] Lecture de splus_admin.amue_tables impossible au parsing — repli "
            f"sur le dernier relevé connu ({_KNOWN_TABLES_VARIABLE}): {type(exc).__name__}: {exc}"
        )
        return _cached_table_choices()


_TABLE_CHOICES = _table_choices()


@dag(
    dag_id='amue_table_manage',
    description="Retrait / activation / purge / config avancée d'une table AMUE déjà suivie",

    # Déclenchement manuel uniquement
    schedule=None,
    start_date=DEFAULT_START_DATE,
    catchup=False,
    max_active_runs=1,

    tags=['amue', 'tables'],

    params={
        'table': Param(
            type='string',
            title='Table',
            enum=_TABLE_CHOICES,
            description="Table à gérer (liste des tables actuellement suivies dans "
                        "splus_admin.amue_tables, calculée au parsing de ce DAG). Champ "
                        "requis — pas de valeur par défaut.",
            section="Action",
        ),
        'action': Param(
            default='disable',
            type='string',
            title='Action',
            enum=['remove', 'enable', 'disable', 'purge_on', 'purge_off', 'configure'],
            values_display={
                'remove': 'Retirer du suivi (données conservées, réversible en ré-ajoutant la table)',
                'enable': 'Activer',
                'disable': 'Désactiver',
                'purge_on': 'Purger avant le prochain import (ajoute à amue_tables_to_purge)',
                'purge_off': 'Ne plus purger avant import (retire de amue_tables_to_purge)',
                'configure': 'Modifier la config avancée (PK, colonne delta, requête ECC)',
            },
            description="Action à appliquer sur la table ci-dessus.",
            section="Action",
        ),
        'confirm_table_name': Param(
            default='',
            type='string',
            title='Confirmation (requis si action = remove)',
            description="Recopiez exactement le nom de la table choisie ci-dessus. "
                        "Ignoré pour toute action autre que 'remove'.",
            section="Action",
        ),
        'advanced_primary_key': Param(
            default='',
            type='string',
            title='Clés primaires (CSV)',
            description="Ex: BUKRS,BELNR,GJAHR. Vide = ne modifie pas la valeur existante. "
                        "Utilisé seulement si action = configure.",
            section="Config avancée (utilisée seulement si action = configure)",
        ),
        'advanced_delta_column': Param(
            default='',
            type='string',
            title='Colonne delta',
            description="Colonne de date pour import différentiel. Vide = ne modifie pas la "
                        "valeur existante. Utilisé seulement si action = configure.",
            section="Config avancée (utilisée seulement si action = configure)",
        ),
        'advanced_ecc_query': Param(
            default='',
            type='string',
            format='multiline',
            title='Requête Oracle ECC',
            description="Requête SQL Oracle pour une table ECC. Vide = ne modifie pas la "
                        "valeur existante. Utilisé seulement si action = configure.",
            section="Config avancée (utilisée seulement si action = configure)",
        ),
    },

    on_failure_callback=send_failure_notification,
    default_args=standard_default_args(),
)
def amue_table_manage():
    """
    Workflow :
        result = apply_table_action()
                    ↓
        send_table_manage_report(result)
    """
    result = apply_table_action()
    send_table_manage_report(result)


amue_table_manage_dag = amue_table_manage()
