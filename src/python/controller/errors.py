"""Errors shared with controller collaborators and API adapters."""

from common import AppError


class ControllerError(AppError):
    """A controller operation could not complete."""


class ModelPageCursorError(ControllerError):
    """The client supplied an invalid cursor for a scoped model page."""


class ModelPageBusyError(ControllerError):
    """The model read lock could not be acquired within the requested budget."""
