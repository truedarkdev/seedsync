"""Project a detached row for the browser. Nothing here authorizes a command."""

from typing import NamedTuple, TypedDict


class ViewFacts(TypedDict):
    state: str
    is_dir: bool
    final_move_active: bool
    final_move_pending: bool
    final_move_succeeded: bool
    complete_local_coverage: bool
    explicitly_stopped: bool
    local_present: bool
    remote_has_transferable_content: bool
    display_size_total: int | None
    display_transferred_size: int | None
    remote_size: int | None
    transferred_size: int | None
    download_progress: int | None
    current_child_active: bool
    local_size: int | None


class RowFacts(ViewFacts):
    remote_present: bool
    is_stoppable: bool


class DownloadView(NamedTuple):
    status: str
    visible_status: str
    total: int | None
    transferred: int | None
    percent: int | None


_ACTIVE = {"queued", "downloading"}
_COMPLETE = {"downloaded", "extracting", "extracted", "validating", "validated", "corrupt"}
_IDLE = {"default", "stopped", "downloaded", "extracted", "validated"}


def _moving(file: ViewFacts) -> bool:
    return (file["state"] in {"default", "downloading", "downloaded"}
            and not file["explicitly_stopped"] and not file["final_move_succeeded"]
            and (file["final_move_active"] or file["final_move_pending"] and file["complete_local_coverage"]))


def _status(file: ViewFacts, *, complete: bool, retained: bool) -> str:
    if _moving(file):
        return "moving"
    state = file["state"]
    if file["explicitly_stopped"] and state in {"default", "downloaded"}:
        return "stopped"
    if state == "default":
        if complete:
            return "downloaded"
        if retained:
            return "stopped"
    return state


def _percent(file: ViewFacts, done: int | None, total: int, *, union: bool, local_only: bool,
             retained: bool) -> int | None:
    if done is None:
        return file["download_progress"]
    if local_only:
        return 100
    live = file["download_progress"]
    if not union and live is not None and (file["state"] == "downloading" or
                                          file["state"] == "default" and retained):
        return min(100, max(0, live))
    if total > 0:
        # Match the browser's round-half-up rule without float conversion.
        return (200 * done + total) // (2 * total)
    return 100 if (file["remote_has_transferable_content"] and file["local_present"]
                   and file["state"] in _COMPLETE) else 0


def project_download(file: ViewFacts, *, fresh_queue: bool = False) -> DownloadView:
    active = file["state"] in _ACTIVE
    local_only = (file["local_present"] and not file["remote_has_transferable_content"]
                  and not active and not _moving(file)
                  and not (file["final_move_pending"] and file["complete_local_coverage"]))
    union_total, union_done = file["display_size_total"], file["display_transferred_size"]
    union = not local_only and union_total is not None and union_done is not None
    local = file["local_size"] or 0
    known_total = local if local_only else union_total if union else file["remote_size"]
    total = known_total or 0
    done = local if local_only else union_done if union else file["transferred_size"]
    # Local length alone may be sparse or an idle resumable file. It
    # supplies neither an activity decision nor transfer credit.
    if done is None and (file["complete_local_coverage"] or file["state"] in _COMPLETE) and not active:
        done = local
    if done is not None:
        done = max(0, min(done, total) if known_total is not None else done)
    complete = (file["complete_local_coverage"] and not file["explicitly_stopped"]
                and (not union or total > 0 and done == total))
    retained = (file["remote_has_transferable_content"] and not complete and total > 0
                and ((done or 0) > 0 or (file["download_progress"] or 0) > 0))
    status = _status(file, complete=complete, retained=retained)
    visible = "local_only" if local_only else status
    if (not local_only and file["is_dir"] and file["current_child_active"] and not file["explicitly_stopped"]
            and file["state"] == "default" and status in {"default", "stopped"}):
        visible = "downloading"
    # Carry the pristine Remote Only baseline through its unstarted Queue.
    # Saved requests and counterless active work have no such baseline.
    pristine = visible == "default" or (visible == "queued" and fresh_queue and not file["current_child_active"])
    if (pristine and file["remote_has_transferable_content"] and not file["local_present"]
            and known_total is not None and done is None and file["download_progress"] is None):
        done = 0
    percent = _percent(file, done, total, union=union, local_only=local_only, retained=retained)
    return DownloadView(status, visible, known_total, done, percent)


def row_actions(file: RowFacts, status: str) -> list[str]:
    """Existing affordances for the root, before any descendant label substitution."""
    actions: list[str] = []
    content, local = file["remote_has_transferable_content"], file["local_present"]
    if content and status in {"default", "stopped", "deleted", "corrupt"}:
        actions.append("queue")
    if file["is_stoppable"] and status in {"queued", "downloading", "moving"}:
        actions.append("stop")
    if local and status in _IDLE:
        actions.append("extract")
    if status == "move_failed" or local and (status in _IDLE or status == "corrupt"):
        actions.append("delete_local")
    if file["remote_present"] and (status in _IDLE or status in {"corrupt", "deleted"}):
        actions.append("delete_remote")
    if local and content and status in {"downloaded", "extracted", "validated", "corrupt"}:
        actions.append("validate")
    if status == "move_failed":
        actions.append("retry_move")
    return actions
