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

function record(scope: string, pending: boolean): any {
    return {
        file_id: JSON.stringify([scope, "leaf.bin"]), path_pair_id: scope, path_pair_name: scope,
        name: "leaf.bin", is_dir: false, local_size: 100, remote_size: 100,
        remote_present: true, local_present: true, remote_has_transferable_content: true,
        transferred_size: 100, display_size_total: 100, display_transferred_size: 100,
        download_progress: 100, state: "downloaded", explicitly_stopped: false,
        complete_local_coverage: true, final_move_pending: pending, final_move_succeeded: !pending,
        is_stoppable: true, children: []
    };
}

describe("scoped model exhaustion rendered projection", () => {
    let model: ModelFileService;
    let http: HttpTestingController;
    let view: ViewFileService;
    let fixture: ComponentFixture<FileComponent>;
    let latest: ViewFile | null;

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
        http = TestBed.inject(HttpTestingController);
        view = TestBed.inject(ViewFileService);
        latest = null;
        view.files.subscribe(files => latest = files.find(file => file.fileId === JSON.stringify(["scope-a", "leaf.bin"])) || null);
        fixture = TestBed.createComponent(FileComponent);
        fixture.componentRef.setInput("options", of(new ViewFileOptions({showDetails: false})));
    });

    afterEach(() => {
        model.deactivateScope();
        http.verify({ignoreCancelled: true});
    });

    function render(): string {
        if (latest == null) { return ""; }
        fixture.componentRef.setInput("file", latest);
        fixture.detectChanges();
        return fixture.nativeElement.querySelector(".status")?.textContent?.trim() || "";
    }

    it("shows continuation v5 over queued unseen-root SSE v4 after exhaustion", fakeAsync(() => {
        const initial = new ReplayEventSource("scope-a");
        const retry = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValues(initial as any, retry as any);
        model.setPageSize(25);
        model.activateScope("scope-a");
        initial.emit("model-page", {model_version: 1, records: [], next_cursor: "first"});
        http.expectOne(req => req.params.get("cursor") === "first").flush({}, {status: 503, statusText: "Unavailable"});
        tick(250);
        retry.emit("model-page", {model_version: 3, records: [], next_cursor: "middle"});
        retry.emit("model-patch", {model_version: 4, records: [record("scope-a", false)], removed_file_ids: []});
        expect(latest).toBeNull();
        http.expectOne(req => req.params.get("cursor") === "middle").flush({model_version: 5,
            records: [record("scope-a", true)], next_cursor: "last"});
        http.expectOne(req => req.params.get("cursor") === "last").flush({}, {status: 503, statusText: "Unavailable"});
        expect(render()).toContain("Moving files");
    }));

    it("shows a newer page record after an unseen root's older queued removal", fakeAsync(() => {
        const initial = new ReplayEventSource("scope-a");
        const retry = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValues(initial as any, retry as any);
        model.setPageSize(25);
        model.activateScope("scope-a");
        initial.emit("model-page", {model_version: 1, records: [], next_cursor: "first"});
        http.expectOne(req => req.params.get("cursor") === "first").flush({}, {status: 503, statusText: "Unavailable"});
        tick(250);
        retry.emit("model-page", {model_version: 3, records: [], next_cursor: "middle"});
        retry.emit("model-patch", {model_version: 4, records: [], removed_file_ids: [JSON.stringify(["scope-a", "leaf.bin"])]});
        const unrelated = {...record("scope-a", true), file_id: "unrelated", name: "unrelated"};
        http.expectOne(req => req.params.get("cursor") === "middle").flush({model_version: 5,
            records: [record("scope-a", true), unrelated], next_cursor: "last"});
        expect(latest).toBeNull();
        http.expectOne(req => req.params.get("cursor") === "last").flush({}, {status: 503, statusText: "Unavailable"});
        expect(render()).toContain("Moving files");
        let files: any;
        model.files.subscribe(value => files = value);
        expect(files.has("unrelated")).toBe(false);
    }));

    it("shows an already-visible root's newer continuation after exhaustion with finite page size", fakeAsync(() => {
        const initial = new ReplayEventSource("scope-a");
        const retry = new ReplayEventSource("scope-a");
        spyOn(ModelEventSourceFactory, "create").and.returnValues(initial as any, retry as any);
        model.activateScope("scope-a");
        initial.emit("model-page", {model_version: 1, records: [record("scope-a", false)], next_cursor: null});
        expect(render()).toContain("Downloaded");
        model.setPageSize(25);
        initial.emit("model-page", {model_version: 2, records: [record("scope-a", false)], next_cursor: "first"});
        initial.emit("model-patch", {model_version: 4, records: [record("scope-a", false)], removed_file_ids: []});
        expect(render()).toContain("Downloaded");
        http.expectOne(req => req.params.get("cursor") === "first").flush({}, {status: 503, statusText: "Unavailable"});
        tick(250);
        retry.emit("model-page", {model_version: 3, records: [record("scope-a", false)], next_cursor: "middle"});
        http.expectOne(req => req.params.get("cursor") === "middle").flush({model_version: 5,
            records: [record("scope-a", true)], next_cursor: "last"});
        expect(render()).toContain("Downloaded");
        http.expectOne(req => req.params.get("cursor") === "last").flush({}, {status: 503, statusText: "Unavailable"});
        expect(render()).toContain("Moving files");
    }));
});
