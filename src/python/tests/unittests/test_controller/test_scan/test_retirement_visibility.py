"""Private directory residue through progressive scanner startup and pair publication."""

from controller import ModelBuilder
from model import ModelFile
from tests.unittests.test_controller.test_scan.test_partial_coverage import _controller, _during_local_scan


def test_empty_retirement_tree_stays_out_of_the_published_pair(tmp_path):
    with _controller(tmp_path, tmp_path / "out") as (controller, scan):
        stage = tmp_path / "one" / "stage"
        name = ".seedsync-retire-" + "a" * 48
        (stage / name / "empty").mkdir(parents=True)
        (tmp_path / "out" / "one" / "z-last").mkdir()
        payload = ".seedsync-retire-" + "b" * 48
        (stage / payload).mkdir()
        (stage / payload / "empty-file").touch()
        (stage / ".user-folder").mkdir()
        key = ModelFile.build_file_id(name, "one")
        local = controller._Controller__local_scan_process
        remote = controller._Controller__remote_scan_process
        builder = controller._Controller__model_builder

        def visible():
            page = controller.get_model_page("one", 100)
            return {row["name"] for row in page["records"]}

        remote.run_loop()
        with _during_local_scan(local, "z-last"):
            controller.process()
            during = visible()
        controller.process()
        settled = visible()
        scan()
        rescanned = visible()
        root = builder.get_local_source_root(key)
        assert root is not None and root.is_staging and root.size == 0
        assert controller.scans.reconciled("one")
        assert (stage / name / "empty").is_dir()
        assert all(name not in listing for listing in (during, settled, rescanned))
        for listing in (settled, rescanned):
            assert {payload, ".user-folder"} <= listing
        assert (stage / payload / "empty-file").is_file()

        # The same bytes without an accepted root in this scan session
        # cannot override an unresolved pair.
        detached = ModelBuilder()
        detached.set_local_files([root])
        detached.set_unknown_local_path_pair_ids({"one"})
        assert detached.build_model().published_file(key) is not None
