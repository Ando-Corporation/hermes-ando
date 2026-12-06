"""Load the explicit provider checkout with the aliases Hermes installs at startup."""

import os
import sys


def load_hermes_source():
    source = os.environ["HERMES_SOURCE"]
    if source not in sys.path:
        sys.path.insert(0, source)
    try:
        from hermes_agent.compat import install
    except ModuleNotFoundError as exc:
        # Releases before the package move did not need this startup step.
        if exc.name not in {"hermes_agent", "hermes_agent.compat"}:
            raise
    else:
        install()
