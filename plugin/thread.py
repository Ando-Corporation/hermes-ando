"""Reads of the Ando thread a message sits in."""

from .protocol import SetupRequired
from .transport import ToolError

try:
    from mcp.shared.exceptions import McpError
except ImportError:  # pragma: no cover - the MCP SDK ships with Hermes
    McpError = ToolError

# Ando answered, and the answer was no: an error result, or an unknown tool.
TOOL_REFUSALS = (ToolError, McpError)


async def thread_root(transport, item):
    """Context for a single-message item: its thread root, when it is a reply."""
    root_id = item.get("thread_root_message_id")
    if not root_id or root_id == item["message_id"]:
        return []
    root = await transport.call("get_message", {"message_id": root_id})
    root = root.get("data", root)
    if (
        root.get("id") != root_id
        or root.get("conversation_id") != item["conversation_id"]
        or root.get("content_truncated")
    ):
        raise SetupRequired("Ando could not recover the original thread root")
    return [root]


async def latest_thread_context(transport, item):
    """Latest thread context and seen_through watermark for a threaded rewake."""
    root_id = item.get("thread_root_message_id")
    if not root_id:
        return None, None
    try:
        result = await transport.call(
            "get_thread_replies",
            {"message_id": root_id, "latest": True, "limit": 20},
        )
    except TOOL_REFUSALS:
        return await thread_root(transport, item) or None, None
    data = result.get("data") if isinstance(result.get("data"), dict) else result
    raw_items = data.get("items") if isinstance(data, dict) else None
    replies = [
        entry
        for entry in (raw_items if isinstance(raw_items, list) else [])
        if isinstance(entry, dict)
        and isinstance(entry.get("id"), str)
        and entry["id"]
        and (
            not entry.get("conversation_id")
            or entry.get("conversation_id") == item["conversation_id"]
        )
    ]
    seen_through = None
    if replies and replies[-1]["id"] != item["message_id"]:
        seen_through = replies[-1]["id"]
    history = []
    root = result.get("thread_root") if isinstance(result, dict) else None
    if (
        isinstance(root, dict)
        and root.get("id") == root_id
        and (
            not root.get("conversation_id")
            or root.get("conversation_id") == item["conversation_id"]
        )
    ):
        if root_id != item["message_id"]:
            history.append(root)
    elif root_id != item["message_id"]:
        history.extend(await thread_root(transport, item))
    history.extend(
        reply for reply in replies if reply["id"] != item["message_id"]
    )
    return history or None, seen_through
