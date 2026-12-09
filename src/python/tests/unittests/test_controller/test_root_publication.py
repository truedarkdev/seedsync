from controller.root_publication import StructuralRootInstall
from model import Model, ModelFile


def _root(name, *children):
    root = ModelFile(name, True)
    root.path_pair_id = "pair"
    for name in children:
        child = ModelFile(name, False)
        child.path_pair_id = "pair"
        root.add_child(child)
    return root


def test_structural_install_keeps_legacy_and_scoped_event_order_and_tree_accounting():
    events = []

    class Listener:
        def file_added(self, file):
            events.append(("added", file.name, file.child_count))

        def file_updated(self, previous, file):
            events.append(("updated", file.name, previous.child_count, file.child_count))

        def model_version_published(self, scope_version, global_version, scope, file_id):
            events.append(("scoped", scope_version, global_version, scope, file_id))

    model = Model()
    previous = _root("existing", "existing.bin")
    model.add_file(previous)
    model.set_tree_file_count(2)
    model.add_listener(Listener())
    added = _root("added", "new.bin")
    replacement = _root("existing", "existing.bin", "other.bin")
    install = StructuralRootInstall(model)
    assert not install.finish()

    install.update(previous, replacement, None, {})
    install.add(added, None)

    assert model.tree_file_count == 2
    assert install.finish() and model.tree_file_count == 5
    assert events == [
        ("updated", "existing", 1, 2),
        ("scoped", 2, 2, "pair", replacement.file_id),
        ("added", "added", 1),
        ("scoped", 3, 3, "pair", added.file_id),
    ]
