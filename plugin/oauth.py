"""Hermes-owned OAuth for existing preview profiles, across the package move."""


def oauth_modules():
    # Import current owners directly. Older supported releases predate the
    # package move; only a missing package selects their compatibility path.
    try:
        from tools.mcp.auth import storage, flows, coordinator
    except ModuleNotFoundError as exc:
        if exc.name not in {"tools.mcp", "tools.mcp.auth"}:
            raise
        from tools import mcp_oauth as storage
        from tools import mcp_oauth as flows
        from tools import mcp_oauth_manager as coordinator
    return storage, flows, coordinator
