"""Old module path, kept for a daemon from before the package split."""

import sys

from cobox.core import restart_test_hook as _module

sys.modules[__name__] = _module
