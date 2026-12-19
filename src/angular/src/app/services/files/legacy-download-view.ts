import {ModelFile} from "./model-file";
import {ViewFile} from "./view-file";

const S = ViewFile.Status;
const F = ModelFile.State;

// Used only for older servers and saved records that predate the view contract.
function legacyActions(file: ModelFile, status: ViewFile.Status) {
    const idle = [S.DEFAULT, S.STOPPED, S.DOWNLOADED, S.EXTRACTED, S.VALIDATED].includes(status);
    const retry = status === S.MOVE_FAILED;
    const available = file.remote_has_transferable_content;
    return {
        isQueueable: available && [S.DEFAULT, S.STOPPED, S.DELETED, S.CORRUPT].includes(status),
        isStoppable: [S.QUEUED, S.DOWNLOADING, S.MOVING].includes(status) && file.is_stoppable,
        isExtractable: file.local_present && idle,
        isLocallyDeletable: retry || file.local_present && (idle || status === S.CORRUPT),
        isRemotelyDeletable: file.remote_present && (idle || status === S.DELETED || status === S.CORRUPT),
        isValidatable: file.local_present && available &&
            [S.DOWNLOADED, S.EXTRACTED, S.VALIDATED, S.CORRUPT].includes(status),
        isMoveRetryable: retry
    };
}

function legacyPercent(file: ModelFile, done: number | null, total: number, union: boolean,
                       retained: boolean, localOnly: boolean): number | null {
    if (done == null) { return null; }
    if (union && total > 0) { return Math.round(100 * done / total); }
    if (file.download_progress != null && (file.state === F.DOWNLOADING || file.state === F.DEFAULT && retained)) {
        return file.download_progress;
    }
    if (localOnly) { return 100; }
    if (file.remote_size > 0) { return Math.round(100 * done / file.remote_size); }
    return file.remote_has_transferable_content && file.local_present &&
        [F.DOWNLOADED, F.EXTRACTING, F.EXTRACTED, F.VALIDATING, F.VALIDATED, F.CORRUPT].includes(file.state) ? 100 : 0;
}

function legacyStatus(file: ModelFile, complete: boolean, retained: boolean, moving: boolean): ViewFile.Status {
    if (file.explicitly_stopped && [F.DEFAULT, F.DOWNLOADED].includes(file.state)) { return S.STOPPED; }
    const status = file.state === F.DEFAULT ? (complete ? S.DOWNLOADED : retained ? S.STOPPED : S.DEFAULT)
        : file.state == null ? null : S[String(file.state).toUpperCase()];
    return moving || file.final_move_pending && file.complete_local_coverage && !file.final_move_succeeded &&
        !file.explicitly_stopped && [S.DOWNLOADED, S.DOWNLOADING].includes(status) ? S.MOVING : status;
}

export function legacyDownloadView(file: ModelFile) {
    const active = [F.QUEUED, F.DOWNLOADING].includes(file.state);
    const moving = file.final_move_active && !file.final_move_succeeded && !file.explicitly_stopped &&
        [F.DEFAULT, F.DOWNLOADING, F.DOWNLOADED].includes(file.state);
    const isLocalOnly = file.local_present && !file.remote_has_transferable_content && !moving &&
        !(file.final_move_pending && file.complete_local_coverage) && !active;
    const union = !isLocalOnly && file.display_size_total != null && file.display_transferred_size != null;
    const local = file.local_size ?? 0;
    const displaySizeTotal = isLocalOnly ? local : union ? file.display_size_total : file.remote_size ?? 0;
    const unknown = active && file.display_size_total == null && file.display_transferred_size == null &&
        file.transferred_size == null && file.download_progress == null;
    const transferredSize = unknown ? null : isLocalOnly ? local :
        union ? file.display_transferred_size : file.transferred_size ?? local;
    const complete = file.complete_local_coverage && !file.explicitly_stopped &&
        (!union || displaySizeTotal > 0 && transferredSize >= displaySizeTotal);
    const retained = file.remote_has_transferable_content && !complete && displaySizeTotal > 0 &&
        (transferredSize > 0 || file.download_progress > 0);
    const percentDownloaded = legacyPercent(file, transferredSize, displaySizeTotal, union, retained, isLocalOnly);
    const root = legacyStatus(file, complete, retained, moving);
    const child = file.current_child_active && file.is_dir && file.state === F.DEFAULT &&
        !file.explicitly_stopped && [S.DEFAULT, S.STOPPED].includes(root);
    return {
        status: child ? S.DOWNLOADING : root, isLocalOnly, transferredSize, displaySizeTotal, percentDownloaded,
        ...legacyActions(file, root)
    };
}
