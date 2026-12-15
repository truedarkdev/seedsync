import os
from types import SimpleNamespace
from unittest.mock import patch

import lftp.lftp as lftp_mod


def patch_lftp_os(**overrides):
    """Replace the LFTP module's OS binding without changing the shared OS module."""
    return patch.object(lftp_mod, "os", SimpleNamespace(**(vars(os) | overrides)))
