# SDK/a2a_mesh/strategies.py
# Ways to undo steps that have no simple "opposite" action.
#
#   snapshot  save what is there before the step, put it back on undo
#             (record updates, config changes, field edits, roster changes)
#   version   the same idea for systems with version history
#             (documents, files, wiki pages, git refs)
#   on-commit steps (emails, messages): use @step(on_commit=True). They run
#             only when everything else succeeded, so a failed run never
#             sends them.

from typing import Any, Callable, Optional

from .client import Snapshot


def snapshot(read: Callable[..., Any], restore: Optional[Callable[[Any], Any]] = None, *,
             restore_url: Optional[str] = None) -> Snapshot:
    """Undo an update by restoring the earlier state.

        @step(undo=snapshot(read=lambda deal_id: crm.get_stage(deal_id) | {"id": deal_id},
                            restore=lambda s: crm.set_stage(s["id"], s["stage"])), cost=0)
        def move_deal(deal_id): crm.set_stage(deal_id, "Closed Won")

    `read` runs just before the step and gets the step's arguments; it may
    ask for only the first few (read=lambda deal_id: ...) or use **kwargs.
    Give `restore` (runs in your process) or `restore_url` (the coordinator
    POSTs {"state": ...} to it, which survives a crash of your process)."""
    return Snapshot(read, restore, restore_url)


def version(read_version: Callable[..., Any], restore_version: Optional[Callable[[Any], Any]] = None,
            *, restore_url: Optional[str] = None) -> Snapshot:
    """Undo an edit by going back to the version that was current before it.

        @step(undo=version(read_version=lambda doc_id: {"doc": doc_id, "rev": docs.rev(doc_id)},
                           restore_version=lambda v: docs.revert(v["doc"], v["rev"])), cost=0)
        def rewrite_doc(doc_id): ...
    """
    return Snapshot(read_version, restore_version, restore_url)


__all__ = ["snapshot", "version"]