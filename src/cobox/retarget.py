"""Old module path, kept for processes and commands from before the package split."""

import sys

from cobox.hangar import retarget as _module

if __name__ == "__main__":
    raise SystemExit(_module.main())

sys.modules[__name__] = _module
