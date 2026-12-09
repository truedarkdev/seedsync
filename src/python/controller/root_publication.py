"""Install selected rendered roots under the caller's model lock."""

from collections.abc import Set

from model import Model, ModelFile


def selected_root_membership(model: Model, selected_ids: Set[str]) -> set[str]:
    """Capture the requested canonical keys before any root notification."""
    if isinstance(model, Model):
        return {file_id for file_id in selected_ids if model.has_root_file(file_id)}
    return model.get_file_ids()


def rendered_node_count(file: ModelFile) -> int:
    children = file.iter_children() if type(file) is ModelFile else file.get_children()
    return 1 + sum(rendered_node_count(child) for child in children)


def current_tree_file_count(model: Model) -> int:
    count = getattr(model, "tree_file_count", 0)
    return count if type(count) is int else 0


class StructuralRootInstall:
    """Account for selected mutations while Model owns versions and notifications."""

    def __init__(self, model: Model) -> None:
        self._model = model
        self._count = current_tree_file_count(model)
        self._changed = False

    def add(self, file: ModelFile, job_identity: tuple[int, str] | None) -> None:
        self._model.add_file(file, structural_job_identity=job_identity)
        self._count += rendered_node_count(file)
        self._changed = True

    def update(
            self, previous: ModelFile, file: ModelFile, job_identity: tuple[int, str] | None,
            publication_context: dict[str, object],
    ) -> None:
        self._model.update_file(file, structural_job_identity=job_identity, publication_context=publication_context)
        self._count += rendered_node_count(file) - rendered_node_count(previous)
        self._changed = True

    def finish(self) -> bool:
        if self._changed:
            self._model.set_tree_file_count(max(0, self._count))
        return self._changed
