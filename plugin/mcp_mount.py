"""Opt-in Ando tools for the Hermes model, through Hermes's own MCP client.

The receiver never gives the model Ando tools, so an agent that wants to create
a channel or answer its first run would otherwise hand-write JSON-RPC.
`hermes ando connect --ando-tools` mounts this agent's MCP URL as
`mcp_servers.ando`. The key lives only in the profile's .env as ANDO_API_KEY;
config.yaml holds the `${ANDO_API_KEY}` reference, which Hermes expands on load.
"""

import hashlib
import hmac
import json
import os
from pathlib import Path
import re

from .connection import ENVIRONMENTS, private_write
from .protocol import SetupRequired

SERVER = "ando"
KEY_ENV = "ANDO_API_KEY"
AUTHORIZATION = "Bearer ${ANDO_API_KEY}"
# Set in gateway.platforms.ando.extra once this plugin owns mcp_servers.ando.
# KEY_MARKER holds a salted PBKDF2 fingerprint of the ANDO_API_KEY value the
# plugin wrote (never the key),
# so it rotates or removes only that value (even after an interrupted
# reconnect) and never a key someone else put there.
MARKER = "ando_tools"
KEY_MARKER = "ando_tools_key"
# The fingerprint of a key being written, kept in the profile until config.yaml
# records it, so an interruption between the two writes keeps ownership.
PENDING = "ando-tools-key-pending.json"
# The receiver claims and acknowledges inbox work. A model doing the same
# would take a message away from the turn that is answering it.
RECEIVER_TOOLS = (
    "get_agent_inbox",
    "acknowledge_agent_inbox_item",
    "acknowledge_agent_inbox_batch",
)
# Turning the tools on is the operator's consent, and only the installer can
# start turns by default, so Hermes does not ask again before each call. Saved
# explicitly so config.yaml shows it; an operator's own value is kept.
TRUST = "full"
TRADEOFF = (
    "Ando tools act as this agent, so anyone allowed to start a turn "
    "(extra.allowed_users; new profiles admit only the member who connected the "
    "agent) can have Hermes read, post and change things in Ando as this agent. "
    "Hermes runs them without asking unless mcp_servers.ando.trust is set to "
    "untrusted."
)
MCP_URLS = {endpoints[0] for endpoints in ENVIRONMENTS.values()}


def _hermes_env():
    from agent.secret_scope import build_profile_secret_scope
    from hermes_cli.config import (
        remove_env_value,
        require_env_writable,
        save_env_value,
    )

    def read(home, key):
        return build_profile_secret_scope(Path(home)).get(key)

    return require_env_writable, save_env_value, remove_env_value, read


def _profile_key(home, env):
    """This profile's own ANDO_API_KEY, or None.

    Never os.environ: a key exported in the shell or inherited from another
    profile is not this profile's, and says nothing about who wrote this one.
    """
    *_, read = env or _hermes_env()
    return read(home, KEY_ENV) or None


def server_entry(connection, existing=None):
    """The plugin's server, keeping an operator's other settings and exclusions."""
    entry = dict(existing or {})
    if entry.get("trust") is None:
        entry["trust"] = TRUST
    entry["url"] = connection["mcp_url"]
    entry["headers"] = {**(entry.get("headers") or {}), "Authorization": AUTHORIZATION}
    tools = dict(entry.get("tools") or {})
    excluded = tools.get("exclude") or []
    excluded = [excluded] if isinstance(excluded, str) else list(excluded)
    tools["exclude"] = excluded + [t for t in RECEIVER_TOOLS if t not in excluded]
    if isinstance(tools.get("include"), list):
        tools["include"] = [t for t in tools["include"] if t not in RECEIVER_TOOLS]
    entry["tools"] = tools
    return entry


def _extra(config):
    return (
        config.get("gateway", {}).get("platforms", {}).get("ando", {}).get("extra")
    )


def _entry(config):
    return (config.get("mcp_servers") or {}).get(SERVER)


def mounted(config):
    """True only for the server this plugin wrote, as its own marker records.

    A server someone added by hand, even with the same URL and header, is
    never changed or removed.
    """
    extra = _extra(config) or {}
    entry = _entry(config)
    return (
        extra.get(MARKER) is True
        and isinstance(entry, dict)
        and entry.get("url") in MCP_URLS
    )


def unmanaged(config):
    """True when an mcp_servers.ando this plugin did not write is configured."""
    return _entry(config) is not None and not mounted(config)


FINGERPRINT_ITERATIONS = 200_000


def _derive(key, salt):
    return hashlib.pbkdf2_hmac(
        "sha256", key.encode(), salt, FINGERPRINT_ITERATIONS
    )[:16].hex()


def fingerprint(key):
    """A salted, slow fingerprint that identifies `key` without storing it."""
    salt = os.urandom(16)
    return f"{salt.hex()}:{_derive(key, salt)}"


RECORD = re.compile(r"[0-9a-f]{32}:[0-9a-f]{32}")


def matches(record, key):
    """Whether `record` is a fingerprint of `key`; anything malformed is not."""
    if not isinstance(record, str) or not key or not RECORD.fullmatch(record):
        return False
    salt, digest = record.split(":")
    return hmac.compare_digest(_derive(key, bytes.fromhex(salt)), digest)


def _pending(home):
    return Path(home) / "ando" / PENDING


def _records(extra, home):
    records = [extra.get(KEY_MARKER)]
    try:
        records.append(json.loads(_pending(home).read_text()).get("fingerprint"))
    except (OSError, ValueError, AttributeError):
        pass
    return records


def _owned_record(extra, current, home):
    """The record proving the plugin wrote `current`, or None."""
    return next((r for r in _records(extra, home) if matches(r, current)), None)


def _owns_key(extra, current, home):
    return _owned_record(extra, current, home) is not None


def settle(home):
    """Call once config.yaml is saved: its fingerprint is now the record."""
    _pending(home).unlink(missing_ok=True)


def apply(config, connection, enable, home, env=None):
    """Mount (True), remove (False) or keep (None) the Ando MCP server.

    Keeping refreshes a mounted server's URL and, when the plugin wrote it,
    the key, since a reconnect rotates it. Writes .env before the caller saves
    config.yaml, so a saved reference never points at a missing key. The
    caller has already written this agent's platform settings, which hold the
    markers, and calls `settle` after saving it. Returns a warning to print,
    or None.
    """
    if enable is False:
        remove(config, home, env)
        return None
    extra = _extra(config)
    owned = mounted(config)
    key = connection["api_key"]
    if not owned:
        extra.pop(MARKER, None)
        extra.pop(KEY_MARKER, None)
        if enable is None:
            return None
    current = _profile_key(home, env)
    if not owned:
        if _entry(config) is not None:
            raise SetupRequired(
                "config.yaml already has an mcp_servers.ando entry this plugin did "
                "not write; rename or remove it, then rerun with --ando-tools"
            )
        if current and current != key:
            raise SetupRequired(
                f"{KEY_ENV} is already set to a different key in this profile; "
                "remove it from the profile's .env, then rerun with --ando-tools"
            )
    if current is None or (current != key and _owns_key(extra, current, home)):
        extra[KEY_MARKER] = _write_key(key, home, env)
    elif current != key:
        # Someone else set or replaced the key, possibly with another agent's:
        # leave it, and take the mount down rather than act as that agent.
        remove(config, home, env)
        return (
            f"Ando tools turned off: {KEY_ENV} in this profile's .env is not this "
            "agent's key and was left as is. Remove it, then rerun with --ando-tools."
        )
    elif _owns_key(extra, current, home):
        # Keep the record that matched, so a rerun leaves config.yaml as is.
        extra[KEY_MARKER] = _owned_record(extra, current, home)
    else:
        extra.pop(KEY_MARKER, None)
    config.setdefault("mcp_servers", {})[SERVER] = server_entry(
        connection, _entry(config) if owned else None
    )
    extra[MARKER] = True
    return None


def _write_key(key, home, env):
    """Write the key, recording its fingerprint as pending only once Hermes
    allows the write, and undoing that record if the key did not change.
    Returns the fingerprint to save in config.yaml."""
    require_writable, save_env, *_ = env or _hermes_env()
    try:
        require_writable(KEY_ENV, "set")
    except ValueError as exc:
        raise SetupRequired(str(exc)) from None
    pending = _pending(home)
    prior = pending.read_bytes() if pending.exists() else None
    record = fingerprint(key)
    private_write(pending, {"fingerprint": record})
    try:
        save_env(KEY_ENV, key)
    except BaseException:
        if _profile_key(home, env) != key:
            if prior is None:
                pending.unlink(missing_ok=True)
            else:
                pending.write_bytes(prior)
        raise
    return record


def remove(config, home, env=None):
    """Remove the server this plugin wrote, and the key if it wrote that too.

    The key goes only while it still holds the value the plugin wrote; a
    value set before opting in, or replaced since, stays. Returns whether a
    server was removed; `unmanaged` tells the caller about one it left.
    """
    extra = _extra(config)
    if not mounted(config):
        if extra:
            extra.pop(MARKER, None)
            extra.pop(KEY_MARKER, None)
        return False
    if _owns_key(extra, _profile_key(home, env), home):
        require_writable, _, remove_env, _ = env or _hermes_env()
        try:
            require_writable(KEY_ENV, "remove")
        except ValueError:
            pass  # Now managed by someone else: leave it, still drop the mount.
        else:
            remove_env(KEY_ENV)
    del config["mcp_servers"][SERVER]
    extra.pop(MARKER, None)
    extra.pop(KEY_MARKER, None)
    return True
