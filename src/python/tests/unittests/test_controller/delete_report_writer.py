"""Native test worker. Spawn and forkserver import this module before reporting.

Keep pytest, controller setup and assertions in the parent test module so the
receipt deadline covers the same startup dependencies as a real local delete.
"""

import os
import struct

from controller.delete.delete_process import DeleteLocalProcess
from ssh import RemoteRemovePermissionError


class ReportWriter(DeleteLocalProcess):
    def __init__(self, path, mode, ready, release, result_writer=None):
        super().__init__(path, "selected", result_writer=result_writer)
        self.mode = mode
        self.ready = ready
        self.release = release

    def run_init(self):
        if self.mode == "startup":
            raise FileNotFoundError("startup path")

    def run_once(self):
        if self.mode == "partial":
            self._report_writer.sendall(b"\x80\x04\x95")
            os.write(self._result_writer.fileno(), struct.pack("!i", 32) + b"x")
        self.ready.set()
        if not self.release.wait(25):
            raise RuntimeError("Test did not release the report writer")
        if self.mode == "large":
            raise RemoteRemovePermissionError("permission detail " * 65536)
