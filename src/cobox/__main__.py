from cobox.core.version import reexec_release

reexec_release()

from cobox.cli import entrypoint  # noqa: E402

entrypoint()
