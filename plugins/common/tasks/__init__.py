"""Tasks partagées entre les DAGs AMUE et ECC."""
from common.tasks.restore_inactive import restore_inactive
from common.tasks.selected_tables import require_selected_tables

__all__ = ['restore_inactive', 'require_selected_tables']
