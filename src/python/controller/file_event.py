"""Detached identifiers for notification consumers that need no model tree."""

from dataclasses import dataclass

from model import ModelFile


@dataclass(frozen=True)
class FileEvent:
    file_id: str
    name: str
    path_pair_id: str | None
    path_pair_name: str | None

    @classmethod
    def capture(cls, file: ModelFile) -> "FileEvent":
        return cls(file.file_id, file.name, file.path_pair_id, file.path_pair_name)
