"""
Layer: infrastructure

Helpers pour l'interaction avec les variables Airflow.

================================================================================
RÔLE DU MODULE
================================================================================

Ce module fournit une interface unifiée pour lire/écrire les variables Airflow,
avec compatibilité automatique entre différentes versions d'Airflow.

POURQUOI CE WRAPPER ?
    Airflow 2.x utilise : from airflow.models import Variable
    Airflow 3.x utilise : from airflow.sdk import Variable

    Ce wrapper détecte automatiquement la version et utilise l'import correct.

================================================================================
USAGE
================================================================================

    from common.infrastructure.config.airflow_helpers import AirflowVariableManager as VarMgr

    # Lecture
    value = VarMgr.get('my_variable', default='fallback')

    # Écriture
    success = VarMgr.set('my_variable', 'new_value')

    # Écriture d'un objet (sérialisé en JSON)
    success = VarMgr.set('config', {'key': 'value'})

================================================================================
SÉRIALISATION
================================================================================

La méthode set() accepte n'importe quel type de valeur :
    - str : stocké tel quel
    - dict/list/int/etc : sérialisé en JSON automatiquement

La méthode get() retourne toujours une string. Pour les objets JSON,
le parsing doit être fait manuellement :
    config = json.loads(VarMgr.get('config'))

================================================================================
"""
import json
import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)


def get_airflow_connection(conn_id: str):
    """
    Récupère une connexion Airflow depuis le store de secrets.

    Compatibilité automatique Airflow 2.x / 3.x :
        - Airflow 3.x SDK : airflow.sdk.Connection
        - Airflow 2.x     : airflow.models.Connection

    Args:
        conn_id: Identifiant de la connexion Airflow

    Returns:
        Objet Connection Airflow
    """
    try:
        from airflow.sdk import Connection
        return Connection.get_connection_from_secrets(conn_id)
    except (ImportError, AttributeError):
        from airflow.models import Connection
        return Connection.get_connection_from_secrets(conn_id)


class AirflowVariableManager:
    """Gestionnaire centralisé pour variables Airflow avec fallback SDK/API"""

    @staticmethod
    def set(key: str, value: Any, description: Optional[str] = None) -> bool:
        """
        Définit une variable Airflow avec fallback automatique

        Returns:
            True si succès, False sinon
        """
        # Sérialise si nécessaire
        if not isinstance(value, str):
            value = json.dumps(value)

        logger.info(f"[VAR_SET] Tentative set '{key}' ({len(value)} chars)")

        # Essai Airflow 3.x SDK - mais attention, Variable.set() peut ne pas exister
        try:
            from airflow.sdk import Variable
            if hasattr(Variable, 'set'):
                Variable.set(key, value, description)
                logger.info(f"[VAR_SET] SUCCESS via SDK pour '{key}'")
                return True
            else:
                logger.info("[VAR_SET] SDK Variable n'a pas de méthode set(), fallback models")
        except ImportError:
            logger.info("[VAR_SET] airflow.sdk non disponible, fallback models")
        except Exception as e:
            logger.error(f"[VAR_SET] SDK Variable.set failed for '{key}': {type(e).__name__}: {e}")
            # Ne pas retourner False ici, essayer le fallback

        # Fallback Airflow 2.x / 3.x models
        try:
            from airflow.models import Variable
            Variable.set(key, value, description=description)
            logger.info(f"[VAR_SET] SUCCESS via models pour '{key}'")
            return True
        except ImportError:
            logger.error("[VAR_SET] airflow.models non disponible non plus!")
            return False
        except Exception as e:
            logger.error(f"[VAR_SET] Models Variable.set failed for '{key}': {type(e).__name__}: {e}")
            return False

    @staticmethod
    def get(key: str, default: Any = None) -> Any:
        """Récupère une variable avec fallback.

        airflow.sdk.Variable.get() ne lève PAS d'exception quand il ne peut pas resoudre la
        variable en dehors d'un contexte d'execution de tache (ex: script manuel `python -c`,
        comme ceux utilises par manage.sh) : il retourne silencieusement `default`, exactement
        comme si la variable n'existait pas. Sans le sentinel ci-dessous, ce cas etait indistinguable
        d'une vraie absence et ne declenchait jamais le fallback vers airflow.models (constate en
        test reel : Variable.get('universite', default='X') renvoyait 'X' alors que la variable
        existe bel et bien — airflow.models.Variable.get() la resout correctement, lui, car il
        interroge directement la base de metadonnees sans dependre d'un contexte d'execution).
        """
        _missing = object()
        try:
            from airflow.sdk import Variable
            value = Variable.get(key, default=_missing)
            if value is not _missing:
                return value
        except (ImportError, AttributeError, KeyError):
            pass
        try:
            from airflow.models import Variable
            return Variable.get(key, default_var=default)
        except (ImportError, AttributeError, KeyError):
            return default

    @staticmethod
    def get_int(key: str, default: int, min_value: Optional[int] = None, max_value: Optional[int] = None) -> int:
        """
        Récupère une variable Airflow entière, avec validation de bornes.

        Args:
            key: nom de la variable Airflow
            default: valeur utilisée si la variable est absente
            min_value: si défini, lève AirflowException si value < min_value
            max_value: si défini, lève AirflowException si value > max_value

        Returns:
            La valeur entière de la variable (ou `default`).

        Raises:
            AirflowException: si la valeur n'est pas un entier valide ou est hors bornes.
        """
        from airflow.exceptions import AirflowException

        raw = AirflowVariableManager.get(key, default=default)
        try:
            value = int(raw)
        except (TypeError, ValueError):
            raise AirflowException(
                f"Variable Airflow '{key}' invalide: '{raw}' n'est pas un entier"
            )

        if min_value is not None and value < min_value:
            raise AirflowException(
                f"Variable Airflow '{key}'={value} doit être >= {min_value}"
            )
        if max_value is not None and value > max_value:
            raise AirflowException(
                f"Variable Airflow '{key}'={value} doit être <= {max_value}"
            )
        return value

    @staticmethod
    def get_or_refresh_json(cache_variable: str, fetch_fn, log_label: Optional[str] = None) -> Any:
        """
        Calcule fetch_fn() et met le résultat en cache dans `cache_variable` (JSON).

        Si fetch_fn() lève une exception (DB/API indisponible, typiquement au
        parsing d'un DAG), retombe sur le dernier résultat mis en cache — ou
        [] si rien n'a jamais été mis en cache. Le parsing du DAG ne doit
        jamais échouer à cause d'une source de données temporairement
        indisponible.

        Args:
            cache_variable: nom de la Variable Airflow utilisée comme cache
            fetch_fn: callable sans argument retournant une valeur sérialisable JSON
            log_label: préfixe des logs (ex. '[DISCOVERY]'); défaut dérivé de cache_variable

        Returns:
            Le résultat de fetch_fn(), ou le contenu du cache en cas d'échec.
        """
        label = log_label or f"[{cache_variable.upper()}]"
        try:
            result = fetch_fn()
            AirflowVariableManager.set(cache_variable, result)
            return result
        except Exception as exc:
            logger.warning(
                f"{label} Récupération impossible au parsing du DAG — repli sur le "
                f"cache '{cache_variable}': {type(exc).__name__}: {exc}"
            )
            raw = AirflowVariableManager.get(cache_variable, default=None)
            try:
                return json.loads(raw) if raw else []
            except (TypeError, ValueError):
                return []

    @staticmethod
    def get_required(key: str, error_msg: Optional[str] = None) -> str:
        """Récupère une variable Airflow requise. Lève AirflowException si absente."""
        from airflow.exceptions import AirflowException

        try:
            value = AirflowVariableManager.get(key)
        except KeyError:
            value = None
        if value is None:
            raise AirflowException(
                error_msg or f"La variable '{key}' doit être définie"
            )
        return value
