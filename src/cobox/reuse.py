"""Old module path, kept for a daemon from before the package split."""

import sys

from cobox.hangar import reuse as _module

sys.modules[__name__] = _module
