import {HttpClientTestingModule, HttpTestingController} from "@angular/common/http/testing";
import {ComponentFixture, fakeAsync, TestBed, tick} from "@angular/core/testing";
import {of} from "rxjs";
import {FileComponent} from "../../../../pages/files/file.component";
import {FileSelectionService} from "../../../../services/files/file-selection.service";
import {ModelEventSourceFactory, ModelFileService} from "../../../../services/files/model-file.service";
import {ViewFile} from "../../../../services/files/view-file";
import {ViewFileOptions} from "../../../../services/files/view-file-options";
import {ViewFileService} from "../../../../services/files/view-file.service";
import {StreamServiceRegistry} from "../../../../services/base/stream-service.registry";
import {LOCAL_STORAGE} from "../../../../services/utils/storage.service";
import {MockStorageService} from "../../../mocks/mock-storage.service";
import {LoggerService} from "../../../../services/utils/logger.service";
import {RestService} from "../../../../services/utils/rest.service";
import {Modal} from "../../../../services/utils/modal.service";
import {ModalAccessibilityService} from "../../../../services/utils/modal-accessibility.service";

class ReplayEventSource {
    readonly listeners = new Map<string, Array<(event: any) => void>>();
    closed = false;
    constructor(public readonly url: string) {}
    addEventListener(type: string, listener: (event: any) => void): void {
        const listeners = this.listeners.get(type) || [];
        listeners.push(listener); this.listeners.set(type, listeners);
    }
    close(): void { this.closed = true; }
    emit(type: string, payload: any = {}): void {
        (this.listeners.get(type) || []).forEach(listener => listener({data: JSON.stringify(payload)}));
    }
}

function downloadedRecord(scope: string, overrides: any = {}): any {
    return {
        file_id: JSON.stringify([scope, "leaf.bin"]), path_pair_id: scope, path_pair_name: scope,
        name: "leaf.bin", is_dir: false, local_size: 100, remote_size: 100,
        remote_present: true, local_present: true, remote_has_transferable_content: true,
        transferred_size: 100, display_size_total: 100, display_transferred_size: 100,
        download_progress: 100, state: "downloaded", explicitly_stopped: false,
        complete_local_coverage: true, final_move_pending: true, final_move_succeeded: false,
        is_stoppable: true, children: [], ...overrides
    };
}

function downloadingRecord(scope: string, name: string): any {
    return {
        file_id: JSON.stringify([scope, name]), path_pair_id: scope, path_pair_name: scope,
        name, is_dir: false, local_size: 20, remote_size: 100,
        remote_present: true, local_present: true, remote_has_transferable_content: true,
        transferred_size: 20, download_progress: 20, state: "downloading",
        explicitly_stopped: false, complete_local_coverage: false,
        final_move_pending: false, final_move_succeeded: false, is_stoppable: true, children: []
    };
}

describe("scoped model continuation through rendered row", () => {
    let model: ModelFileService;
    let view: ViewFileService;
    let http: HttpTestingController;
    let fixture: ComponentFixture<FileComponent>;
    let latest: ViewFile | null;
    let visible: ViewFile[];

    beforeEach(() => {
        TestBed.configureTestingModule({
            imports: [HttpClientTestingModule, FileComponent],
            providers: [
                LoggerService, RestService, ModelFileService, FileSelectionService, ViewFileService,
                {provide: StreamServiceRegistry, useFactory: (service: ModelFileService) => ({modelFileService: service}), deps: [ModelFileService]},
                {provide: LOCAL_STORAGE, useClass: MockStorageService},
                {provide: Modal, useValue: {}}, {provide: ModalAccessibilityService, useValue: {}}
            ]
        });
        model = TestBed.inject(ModelFileService);
        view = TestBed.inject(ViewFileService);
        http = TestBed.inject(HttpTestingController);
        latest = null;
        view.files.subscribe(files => {
            visible = files.toArray();
            latest = files.find(file => file.fileId === JSON.stringify(["scope-a", "leaf.bin"])) || null;
        });
        fixture = TestBed.createComponent(FileComponent);
        fixture.componentRef.setInput("options", of(new ViewFileOptions({showDetails: false})));
    });

    afterEach(() => {
        model.deactivateScope();
        http.verify({ignoreCancelled: true});
    });

    function render(): string {
        fixture.componentRef.setInput("file", latest);
        fixture.detectChanges();
        return fixture.nativeElement.querySelector(".status")?.textContent?.trim() || "";
    }

    it("queues delivered status SSE during root continuation, then renders the newer lifecycle state", () => {
        const stream = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValue(stream as any);
        model.activateScope("scope-a");
        stream.emit("model-page", {model_version: 10, records: [downloadedRecord("scope-a")], next_cursor: "roots-2"});
        const generation = (model as any)._generation;
        const initialText = render();
        expect(initialText).toContain("Moving files");
        expect(fixture.nativeElement.querySelector("img#moving-files")).not.toBeNull();

        stream.emit("model-invalidate", {
            model_version: 12,
            records: [downloadedRecord("scope-a", {final_move_pending: false, final_move_succeeded: true})],
            removed_file_ids: []
        });
        expect((model as any)._generation).toBe(generation);
        expect(render()).toContain("Downloaded");
        expect((model as any)._pendingRecords.size).toBe(1);

        http.expectOne(request => request.url === "/server/model/v1/pairs/scope-a/roots" &&
            request.params.get("cursor") === "roots-2").flush({
                model_version: 11,
                records: [downloadedRecord("scope-a"), downloadingRecord("scope-a", "other.bin")],
                next_cursor: null
            });
        expect((model as any)._pendingRecords.size).toBe(0);
        expect(render()).toContain("Downloaded");
        expect(fixture.nativeElement.querySelector("img#downloaded")).not.toBeNull();
        expect(fixture.nativeElement.querySelector("img#moving-files")).toBeNull();
        expect((model as any)._scopeId).toBe("scope-a");
    });

    it("does not render a late old-scope stream event or cancelled continuation over the new scope", () => {
        const oldStream = new ReplayEventSource("scope-a");
        const newStream = new ReplayEventSource("scope-b");
        spyOn(ModelEventSourceFactory, "create").and.returnValues(oldStream as any, newStream as any);
        model.activateScope("scope-a");
        oldStream.emit("model-page", {model_version: 20, records: [downloadedRecord("scope-a")], next_cursor: "late-root"});
        const oldGeneration = (model as any)._generation;
        const lateRequest = http.expectOne(request => request.url === "/server/model/v1/pairs/scope-a/roots" &&
            request.params.get("cursor") === "late-root");

        model.activateScope("scope-b");
        expect((model as any)._generation).toBeGreaterThan(oldGeneration);
        expect(oldStream.closed).toBe(true);
        expect(lateRequest.cancelled).toBe(true);
        oldStream.emit("model-invalidate", {
            model_version: 999,
            records: [downloadedRecord("scope-a", {final_move_pending: false, final_move_succeeded: true})],
            removed_file_ids: []
        });
        oldStream.emit("model-page", {model_version: 1000, records: [downloadedRecord("scope-a")], next_cursor: null});
        newStream.emit("model-page", {
            model_version: 1,
            records: [downloadingRecord("scope-b", "new-scope.bin")], next_cursor: null
        });
        expect((model as any)._scopeId).toBe("scope-b");
        expect((model as any)._records.size).toBe(1);
        expect((model as any)._records.keySeq().first()).toBe(JSON.stringify(["scope-b", "new-scope.bin"]));
        expect(latest).toBeNull();
        fixture.componentRef.setInput("file", visible[0]);
        fixture.detectChanges();
        expect(fixture.nativeElement.querySelector(".status")?.textContent).not.toContain("Downloaded");
        http.verify({ignoreCancelled: true});
    });

    it("renders a delivered update on both held attempts and ignores the obsolete stream after failure", fakeAsync(() => {
        const first = new ReplayEventSource("scope-a");
        const retry = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValues(first as any, retry as any);
        model.activateScope("scope-a");
        first.emit("model-page", {model_version: 10, records: [downloadedRecord("scope-a")], next_cursor: "first"});
        const request = http.expectOne(req => req.params.get("cursor") === "first");
        first.emit("model-patch", {model_version: 11, records: [downloadedRecord("scope-a", {
            final_move_pending: false, final_move_succeeded: true
        })], removed_file_ids: []});
        expect(render()).toContain("Downloaded");
        request.flush({}, {status: 503, statusText: "Unavailable"});
        expect(latest).not.toBeNull();
        if (latest != null) { expect(render()).toContain("Downloaded"); }
        tick(250);
        expect(first.closed).toBe(true);
        retry.emit("model-page", {model_version: 1, records: [downloadedRecord("scope-a")], next_cursor: "retry"});
        const retryRequest = http.expectOne(req => req.params.get("cursor") === "retry");
        expect(render()).toContain("Moving files");
        retry.emit("model-patch", {model_version: 2, records: [downloadedRecord("scope-a", {
            final_move_pending: false, final_move_succeeded: true
        })], removed_file_ids: []});
        expect(render()).toContain("Downloaded");
        first.emit("model-page", {model_version: 999, records: [downloadedRecord("scope-a")], next_cursor: null});
        expect(render()).toContain("Downloaded");
        model.deactivateScope();
        expect(retryRequest.cancelled).toBe(true);
        expect(latest).toBeNull();
    }));

    it("cancels a held continuation after the view is destroyed and its scope deactivated", () => {
        const stream = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValue(stream as any);
        model.activateScope("scope-a");
        stream.emit("model-page", {model_version: 1, records: [downloadedRecord("scope-a")], next_cursor: "held"});
        const held = http.expectOne(req => req.params.get("cursor") === "held");
        expect(render()).toContain("Moving files");
        fixture.destroy();
        model.deactivateScope();
        expect(held.cancelled).toBe(true);
        expect(stream.closed).toBe(true);
    });

    it("renders only the exact active final move through incomplete and complete inventory candidates", () => {
        const stream = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValue(stream as any);
        model.activateScope("scope-a");
        const partial = {state: "default", is_dir: true, local_size: 60, transferred_size: 60,
            complete_local_coverage: false, final_move_pending: false, final_move_active: true};
        stream.emit("model-page", {model_version: 1, records: [downloadedRecord("scope-a", partial)], next_cursor: null});
        expect(render()).toContain("Moving files");

        const publish = (version: number, overrides: object): void => stream.emit("model-patch", {
            model_version: version, records: [downloadedRecord("scope-a", overrides)], removed_file_ids: []
        });
        publish(2, {is_dir: true, final_move_pending: false, final_move_active: true});
        expect(render()).toContain("Moving files");
        publish(3, {...partial, explicitly_stopped: true});
        expect(render()).toContain("Stopped");
        publish(4, {is_dir: true, final_move_pending: false, final_move_active: false, final_move_succeeded: true});
        expect(render()).toContain("Downloaded");
    });

    it("keeps a completed inventory's delivered update after failure until a new epoch publishes", fakeAsync(() => {
        const first = new ReplayEventSource("scope-a");
        const retry = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValues(first as any, retry as any);
        model.activateScope("scope-a");
        first.emit("model-page", {model_version: 10, records: [downloadedRecord("scope-a"),
            downloadingRecord("scope-a", "other.bin")], next_cursor: null});
        first.emit("model-page", {model_version: 11, records: [downloadedRecord("scope-a")], next_cursor: "held"});
        first.emit("model-patch", {model_version: 12, records: [downloadedRecord("scope-a", {
            final_move_pending: false, final_move_succeeded: true
        })], removed_file_ids: []});
        expect(render()).toContain("Downloaded");
        http.expectOne(req => req.params.get("cursor") === "held")
            .flush({}, {status: 503, statusText: "Unavailable"});
        expect(render()).toContain("Downloaded");
        expect(visible.length).toBe(2);
        tick(250);
        expect(render()).toContain("Downloaded");
        retry.emit("model-page", {model_version: 1, records: [downloadedRecord("scope-a")], next_cursor: "new"});
        expect(render()).toContain("Moving files");
        http.expectOne(req => req.params.get("cursor") === "new").flush({model_version: 1,
            records: [downloadingRecord("scope-a", "other.bin")], next_cursor: null});
        expect(render()).toContain("Moving files");
        expect(visible.length).toBe(2);
    }));
});
