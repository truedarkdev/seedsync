"""Exercise an accepted TCP connection that never sends its SSH greeting."""
from pathlib import Path
import select
import socket
import tempfile
import time

import pytest

from lftp import Lftp
from tests.utils import requires_live_ssh


@requires_live_ssh
@pytest.mark.timeout(55)
def test_silent_greeting_retries_the_transfer_without_a_second_queue():
    with socket.socket() as listener, tempfile.TemporaryDirectory() as work:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        listener.settimeout(21)
        root = Path(work)
        root.chmod(0o755)
        source, local = root / "source", root / "local"
        source.mkdir(mode=0o755)
        local.mkdir()
        (source / "probe").write_bytes(b"single request")
        (source / "probe").chmod(0o644)
        client = Lftp("127.0.0.1", listener.getsockname()[1], "seedsynctest", None)
        try:
            client.set_base_remote_dir_path(str(source))
            client.set_base_local_dir_path(str(local))
            client.queue("probe", False)
            stalled, _ = listener.accept()
            with stalled:
                stalled.settimeout(20)
                assert stalled.recv(1024).startswith(b"SSH-")
                # The server never replies. LFTP must abandon just this connection.
                assert not stalled.recv(1024)
            retry, _ = listener.accept()
            with retry, socket.create_connection(("127.0.0.1", 22), timeout=3) as server:
                # The second attempt reaches the fixture's real SFTP server.
                sockets = {retry: server, server: retry}
                deadline = time.monotonic() + 8
                target = local / "probe"
                while time.monotonic() < deadline and not (target.exists() and target.stat().st_size == 14):
                    for stream in select.select(list(sockets), [], [], .1)[0]:
                        data = stream.recv(65536)
                        assert data
                        sockets[stream].sendall(data)
                assert (local / "probe").read_bytes() == b"single request"
        finally:
            client.exit()
