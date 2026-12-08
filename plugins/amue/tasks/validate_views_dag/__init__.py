"""Tasks pour le DAG de validation des vues custom AMUE (dry-run).

`detect_active_schema` est réutilisée telle quelle depuis `refresh_views_dag`
(même détection de schéma actif, inutile de la dupliquer)."""
from amue.tasks.refresh_views_dag import detect_active_schema
from amue.tasks.validate_views_dag.validate_custom_views import validate_custom_views
from amue.tasks.validate_views_dag.send_validation_report import send_validation_report

__all__ = ['detect_active_schema', 'validate_custom_views', 'send_validation_report']
