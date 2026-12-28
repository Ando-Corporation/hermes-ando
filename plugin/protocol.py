"""Provider-independent checks for the documented ando.realtime.v1 wire shape."""

import os
import re
from urllib.parse import urlsplit

PROTOCOL = "ando.realtime.v1"

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)


def conversation_uuid(value):
    """Require a chat UUID; preserve its case-sensitive stored identity."""
    if not isinstance(value, str) or not _UUID.fullmatch(value):
        raise SetupRequired("Ando posts require a conversation UUID; chat names and aliases are not supported")
    return value


def parse_send_target(target_ref):
    """Hermes target suffix: chat UUID or workspace/agent/chat, plus :thread."""
    if not isinstance(target_ref, str):
        return None
    chat_id, separator, thread_id = target_ref.strip().partition(":")
    parts = chat_id.split("/")
    if len(parts) not in {1, 3} or any(not _UUID.fullmatch(part) for part in parts):
        return None
    if separator and not _UUID.fullmatch(thread_id):
        return None
    return chat_id, thread_id if separator else None


class SetupRequired(RuntimeError):
    """A permanent failure: stop rather than silently pair or drop a replay gap."""


class DeliveryBusy(RuntimeError):
    """No send was started; the caller can retry after the current operation."""


def resource_origin(resource_url):
    url = urlsplit(resource_url)
    local = url.hostname in {"localhost", "127.0.0.1", "::1"}
    if (
        url.scheme != "https" and not (url.scheme == "http" and local)
    ) or not url.netloc:
        raise SetupRequired(
            "Ando requires HTTPS (HTTP is allowed only for local development)"
        )
    if url.username or url.password or url.fragment or url.query:
        raise SetupRequired("Invalid Ando MCP resource URL")
    return f"{url.scheme}://{url.netloc}"


def verify_identity(result, workspace_id, membership_id=None, agent_name=None):
    identity = result.get("identity", {})
    if (
        identity.get("identity_type") != "agent"
        or identity.get("workspace_id") != workspace_id
    ):
        raise SetupRequired("Ando connection is not the requested workspace's agent")
    actual = identity.get("workspace_membership_id")
    if (
        not isinstance(actual, str)
        or not actual
        or (membership_id and actual != membership_id)
    ):
        raise SetupRequired("Ando connection belongs to a different agent")
    if agent_name is not None and identity.get("display_name") != agent_name:
        raise SetupRequired("Ando agent name does not match this creation request")
    return identity


def verify_ticket(ticket, origin, membership_id):
    target = urlsplit(ticket.get("url", ""))
    source = urlsplit(origin)
    scheme = "wss" if source.scheme == "https" else "ws"
    if (target.scheme, target.netloc) != (scheme, source.netloc):
        raise SetupRequired("Ando realtime ticket returned an unexpected server")
    if ticket.get("protocol") != PROTOCOL or not isinstance(
        ticket.get("resume_cursor"), str
    ):
        raise SetupRequired("Ando realtime ticket has an unsupported protocol")
    subscriptions = ticket.get("subscriptions")
    if not subscriptions or any(
        sub.get("target") != {"id": membership_id, "type": "workspace_membership"}
        for sub in subscriptions
    ):
        raise SetupRequired("Ando realtime subscription belongs to a different agent")


def verify_workspace_info(info, workspace_id, installer_id=None):
    if info.get("workspace", {}).get("workspace_id") != workspace_id:
        raise SetupRequired("Ando workspace orientation does not match this agent")
    installer = info.get("installed_by") or {}
    actual = installer.get("workspace_membership_id")
    if not actual or (installer_id is not None and actual != installer_id):
        raise SetupRequired(
            "Ando installer is missing or differs from the configured installer"
        )
    return actual


def message_reference(frame, workspace_id, membership_id):
    event = frame.get("payload", {})
    if event.get("workspace_id") != workspace_id:
        raise SetupRequired("Received an event from a different workspace")
    if event.get("type") != "message.created":
        return None
    obj = event.get("data", {}).get("object", {})
    required = [
        event.get("id"),
        obj.get("id"),
        obj.get("conversation_id"),
        obj.get("authorWorkspaceMembershipId"),
    ]
    if not all(isinstance(value, str) and value for value in required):
        raise SetupRequired("Malformed Ando message event")
    if obj["authorWorkspaceMembershipId"] == membership_id:
        return None
    return {
        "event_id": event["id"],
        "message_id": obj["id"],
        "conversation_id": obj["conversation_id"],
        "author_id": obj["authorWorkspaceMembershipId"],
        # The agent answers every message in its thread, so a top-level
        # message is the root of the thread its reply starts. Follow-ups and
        # approvals there then find this turn's Hermes session.
        "thread_id": event.get("related", {}).get("thread_root_message_id")
        or obj["id"],
    }


def local_allowed_users(extra):
    """Explicit operator policy, else installer-only.

    New profiles created by `hermes ando connect` save the installer's ID.
    Profiles created by 0.2.18 to 0.2.21 saved ["*"], which is kept.
    """
    if os.getenv("ANDO_ALLOW_ALL_USERS", "").lower() in {"1", "true", "yes"}:
        return ["*"]
    if "ANDO_ALLOWED_USERS" in os.environ:
        return [value.strip() for value in os.environ["ANDO_ALLOWED_USERS"].split(",")
                if value.strip()]
    values = extra.get("allowed_users", [extra.get("installer_id")])
    if not isinstance(values, list) or any(not isinstance(v, str) or not v for v in values):
        raise SetupRequired("Ando allowed_users must be a list of membership IDs")
    return values


def lock_acquired(result):
    """Hermes's acquire_scoped_lock returns (acquired, owner); older releases a bool."""
    return bool(result[0]) if isinstance(result, tuple) else bool(result)


def release_scoped_lock(scope, identity):
    """Hermes moved this out of gateway.status (hermes-agent 861a0299, 2026-10-17)."""
    try:
        from gateway.status_scoped_locks import release_scoped_lock as release
    except ImportError:
        from gateway.status import release_scoped_lock as release
    release(scope, identity)


# Bare replies the member may type for "Reply /approve to run it once". Each
# becomes the slash command Hermes already lets through a blocked turn.
PLAIN_APPROVALS = {
    "approve": "/approve",
    "approve once": "/approve",
    "approve session": "/approve session",
    "approve always": "/approve always",
    "yes": "/approve",
    "deny": "/deny",
    "no": "/deny",
}


def approval_command(text):
    """The /approve or /deny command a member's reply amounts to, else None."""
    text = " ".join((text or "").split())
    if text.split(" ", 1)[0].lower() in {"/approve", "/deny"}:
        return text
    return PLAIN_APPROVALS.get(text.lower())


# Exact sentinel Hermes outputs when a turn should complete cleanly without
# posting an Ando message (for example, an acknowledgement with nothing to add).
SILENT_REPLY_TOKEN = "NO_REPLY"


def is_silent_reply(content):
    """Whether content is the explicit silent-completion sentinel."""
    return isinstance(content, str) and content.strip() == SILENT_REPLY_TOKEN


def mentions_member(content, membership_id):
    """Whether Ando message markup explicitly mentions membership_id."""
    if not isinstance(content, str) or not membership_id:
        return False
    return (
        f"<!workspace_membership:{membership_id}|" in content
        or f"<!workspace_membership:{membership_id}>" in content
    )
