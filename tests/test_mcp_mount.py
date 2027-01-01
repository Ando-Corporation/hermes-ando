"""Opt-in Ando tools: Hermes's own MCP client mounts this agent's MCP URL."""

import argparse
import copy
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hermes_test_support import load_hermes_source

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugin import mcp_mount
from plugin.cli import connect, execute, setup_parser
from plugin.connection import private_write
from plugin.protocol import SetupRequired
from test_cli import Transport
from test_invitation import VALUE

ENTRY = {
    "url": VALUE["mcp_url"],
    "headers": {"Authorization": "Bearer ${ANDO_API_KEY}"},
    "tools": {
        "exclude": [
            "get_agent_inbox",
            "acknowledge_agent_inbox_item",
            "acknowledge_agent_inbox_batch",
        ]
    },
    "trust": "untrusted",
}


class Env:
    """Stands in for one profile's .env and Hermes's helpers for it, which also
    publish to os.environ."""

    def __init__(self, blocked=False):
        self.values = {}
        self.blocked = blocked
        self.fail_save = False

    def require_writable(self, key, action):
        if self.blocked:
            raise ValueError(f"{key} is managed by your administrator")

    def save(self, key, value):
        if self.fail_save:
            raise OSError("disk full")
        self.values[key] = value
        os.environ[key] = value

    def remove(self, key):
        self.values.pop(key, None)
        os.environ.pop(key, None)

    def helpers(self):
        return self.require_writable, self.save, self.remove, self.read

    def read(self, home, key):
        return self.values.get(key)


def args(**values):
    return SimpleNamespace(
        invite_stdin=False, credential_stdin=False, name=None, **values
    )


class MountTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ))
        os.environ.pop("ANDO_API_KEY", None)
        self.home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        private_write(self.home / "ando/connection.json", VALUE)
        self.env = Env()
        self.enterContext(patch("plugin.cli.preflight", lambda value: None))
        self.enterContext(patch("plugin.cli.AndoTransport", Transport))

    async def run_connect(self, config, connection=VALUE, **flags):
        # A different connection arrives as a reconnect's redemption response.
        reconnect = connection is not VALUE
        saved = []
        output = io.StringIO()
        with (
            redirect_stdout(output),
            patch("sys.stdin", io.StringIO(json.dumps(connection))),
        ):
            await connect(
                SimpleNamespace(
                    invite_stdin=False,
                    credential_stdin=reconnect,
                    name=None,
                    **flags,
                ),
                self.home,
                config,
                lambda value: saved.append(copy.deepcopy(value)),
                self.env.helpers(),
            )
        self.assertNotIn(connection["api_key"], output.getvalue())
        self.assertNotIn(connection["api_key"], json.dumps(saved))
        return saved[-1], output.getvalue()

    async def test_tools_stay_off_unless_asked(self):
        saved, output = await self.run_connect({})
        self.assertNotIn("mcp_servers", saved)
        self.assertEqual(self.env.values, {})
        self.assertIn("--ando-tools", output)
        self.assertIn("as this agent", output)

    async def test_opt_in_mounts_the_server_with_the_key_only_in_env(self):
        other = {"url": "https://example.invalid/mcp"}
        saved, output = await self.run_connect(
            {"mcp_servers": {"other": other}}, ando_tools=True
        )
        self.assertEqual(saved["mcp_servers"], {"other": other, "ando": ENTRY})
        self.assertIs(saved["gateway"]["platforms"]["ando"]["extra"]["ando_tools"], True)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})
        self.assertIn("Ando tools are on", output)
        self.assertIn("anyone allowed to start a turn", output)

    async def test_rerunning_is_idempotent_and_follows_a_rotated_key(self):
        first, _ = await self.run_connect({}, ando_tools=True)
        # As Hermes loads it: the reference expanded from the profile's .env.
        loaded = copy.deepcopy(first)
        loaded["mcp_servers"]["ando"]["headers"]["Authorization"] = (
            f"Bearer {VALUE['api_key']}"
        )
        again, _ = await self.run_connect(copy.deepcopy(loaded))
        self.assertEqual(again["mcp_servers"], first["mcp_servers"])
        self.assertEqual(again["gateway"], first["gateway"])
        rotated = dict(VALUE, api_key="rotated-private-key")
        third, output = await self.run_connect(copy.deepcopy(loaded), rotated)
        self.assertEqual(third["mcp_servers"], first["mcp_servers"])
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "rotated-private-key"})
        self.assertIn("Ando tools are on", output)

    async def test_opt_out_removes_only_the_mounted_server(self):
        first, _ = await self.run_connect(
            {"mcp_servers": {"other": {"url": "https://example.invalid/mcp"}}},
            ando_tools=True,
        )
        saved, output = await self.run_connect(first, ando_tools=False)
        self.assertNotIn("ando_tools", saved["gateway"]["platforms"]["ando"]["extra"])
        self.assertEqual(
            saved["mcp_servers"], {"other": {"url": "https://example.invalid/mcp"}}
        )
        self.assertEqual(self.env.values, {})
        self.assertIn("removed", output)

    async def test_never_replaces_an_ando_server_it_did_not_write(self):
        # Including one added by hand that looks exactly like the plugin's.
        for foreign in (
            copy.deepcopy(ENTRY),
            {"url": "https://mcp.ando.so/mcp", "auth": "oauth"},
            {"url": "https://example.invalid/mcp", "headers": ENTRY["headers"]},
        ):
            config = {"mcp_servers": {"ando": foreign}}
            with self.assertRaisesRegex(SetupRequired, "did not write"):
                await self.run_connect(copy.deepcopy(config), ando_tools=True)
            for flags in ({}, {"ando_tools": False}):
                saved, output = await self.run_connect(copy.deepcopy(config), **flags)
                self.assertEqual(saved["mcp_servers"], {"ando": foreign})
                self.assertNotIn("ando_tools", saved["gateway"]["platforms"]["ando"]["extra"])
                # Never claims the tools are off while that entry still mounts them.
                self.assertIn("may still have Ando tools", output)
                self.assertNotIn("removed", output)
            self.assertFalse(mcp_mount.remove(config, self.home, self.env.helpers()))
            self.assertEqual(config["mcp_servers"], {"ando": foreign})
        self.assertEqual(self.env.values, {})

    async def test_never_overwrites_another_ando_api_key(self):
        self.env.save("ANDO_API_KEY", "someone-elses-key")
        with self.assertRaisesRegex(SetupRequired, "different key"):
            await self.run_connect({}, ando_tools=True)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "someone-elses-key"})

    async def test_reports_a_locked_env_instead_of_half_mounting(self):
        self.env.blocked = True
        with self.assertRaisesRegex(SetupRequired, "administrator"):
            await self.run_connect({}, ando_tools=True)
        self.assertEqual(self.env.values, {})
        self.assertFalse((self.home / "ando" / mcp_mount.PENDING).exists())

    async def test_never_claims_a_key_an_administrator_provisioned_after_a_refusal(self):
        self.env.blocked = True
        with self.assertRaises(SetupRequired):
            await self.run_connect({}, ando_tools=True)
        # The administrator then provisions the same key themselves.
        self.env.save("ANDO_API_KEY", VALUE["api_key"])
        self.env.blocked = False
        first, _ = await self.run_connect({}, ando_tools=True)
        self.assertNotIn("ando_tools_key", first["gateway"]["platforms"]["ando"]["extra"])
        saved, output = await self.run_connect(first, ando_tools=False)
        self.assertNotIn("ando", saved.get("mcp_servers", {}))
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})
        self.assertIn("removed", output)

    async def test_failed_env_write_leaves_no_pending_claim(self):
        self.env.fail_save = True
        with self.assertRaises(OSError):
            await self.run_connect({}, ando_tools=True)
        self.assertFalse((self.home / "ando" / mcp_mount.PENDING).exists())

    def test_locked_env_still_drops_the_mount(self):
        markers = {
            "ando_tools": True,
            "ando_tools_key": mcp_mount.fingerprint(VALUE["api_key"]),
        }
        config = {
            "mcp_servers": {"ando": copy.deepcopy(ENTRY)},
            "gateway": {"platforms": {"ando": {"extra": dict(markers)}}},
        }
        self.env.save("ANDO_API_KEY", VALUE["api_key"])
        self.env.blocked = True
        self.assertTrue(mcp_mount.remove(config, self.home, self.env.helpers()))
        self.assertEqual(config["mcp_servers"], {})
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})

    def test_disconnect_removes_the_mounted_server_and_its_own_key(self):
        markers = {
            "ando_tools": True,
            "ando_tools_key": mcp_mount.fingerprint(VALUE["api_key"]),
        }
        config = {
            "mcp_servers": {"ando": copy.deepcopy(ENTRY)},
            "gateway": {"platforms": {"ando": {"extra": dict(markers)}}},
        }
        self.env.save("ANDO_API_KEY", VALUE["api_key"])
        self.assertTrue(mcp_mount.remove(config, self.home, self.env.helpers()))
        self.assertEqual(config["mcp_servers"], {})
        self.assertEqual(config["gateway"]["platforms"]["ando"]["extra"], {})
        self.assertEqual(self.env.values, {})
        self.assertFalse(mcp_mount.remove(config, self.home, self.env.helpers()))

    async def test_keeps_operator_settings_and_exclusions_on_rerun(self):
        first, _ = await self.run_connect({}, ando_tools=True)
        edited = copy.deepcopy(first)
        entry = edited["mcp_servers"]["ando"]
        entry["timeout"] = 30
        entry["tools"] = {
            "exclude": ["create_channel"],
            "include": ["create_channel", "get_agent_inbox", "send_message"],
        }
        saved, _ = await self.run_connect(edited)
        entry = saved["mcp_servers"]["ando"]
        self.assertEqual(entry["timeout"], 30)
        self.assertEqual(entry["headers"], ENTRY["headers"])
        self.assertEqual(
            entry["tools"]["exclude"], ["create_channel", *ENTRY["tools"]["exclude"]]
        )
        self.assertEqual(entry["tools"]["include"], ["create_channel", "send_message"])

    async def test_never_removes_a_key_it_did_not_write(self):
        # Set before opting in: shared with something else in this profile.
        self.env.save("ANDO_API_KEY", VALUE["api_key"])
        first, _ = await self.run_connect({}, ando_tools=True)
        self.assertNotIn("ando_tools_key", first["gateway"]["platforms"]["ando"]["extra"])
        saved, _ = await self.run_connect(first, ando_tools=False)
        self.assertNotIn("ando", saved.get("mcp_servers", {}))
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})

    async def test_ignores_another_key_in_the_ambient_environment(self):
        # Exported in the shell, or another profile's: never this profile's key.
        os.environ["ANDO_API_KEY"] = "ambient-key"
        first, output = await self.run_connect({}, ando_tools=True)
        self.assertIn("Ando tools are on", output)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})
        self.assertIn("ando_tools_key", first["gateway"]["platforms"]["ando"]["extra"])

        os.environ["ANDO_API_KEY"] = "ambient-key"
        rotated = dict(VALUE, api_key="rotated-private-key")
        second, output = await self.run_connect(copy.deepcopy(first), rotated)
        self.assertIn("Ando tools are on", output)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "rotated-private-key"})

        os.environ["ANDO_API_KEY"] = "ambient-key"
        await self.run_connect(second, ando_tools=False)
        self.assertEqual(self.env.values, {})

    async def test_the_agents_key_in_the_ambient_environment_is_not_the_profiles(self):
        # The gateway may start without the shell that exported it.
        os.environ["ANDO_API_KEY"] = VALUE["api_key"]
        first, _ = await self.run_connect({}, ando_tools=True)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})
        # An ambient copy proves nothing about a profile key someone replaced.
        self.env.values["ANDO_API_KEY"] = "another-agents-key"
        self.assertEqual(os.environ["ANDO_API_KEY"], VALUE["api_key"])
        self.assertTrue(mcp_mount.remove(first, self.home, self.env.helpers()))
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "another-agents-key"})

    async def test_reports_who_the_gateway_admits_wherever_hermes_saved_it(self):
        def extra(allowed):
            return {"ando": {"extra": {"allowed_users": allowed}}}

        first, output = await self.run_connect({})
        self.assertIn("Only the member who connected this agent", output)
        self.assertIn("""allowed_users '["*"]'`""", output)
        for config, everyone in (
            # `hermes config set` moves the list to the top-level block.
            ({"platforms": extra(["*"])}, True),
            ({"platforms": extra(["human"])}, False),
            ({"gateway": {**first["gateway"], **extra(["*"])}}, True),
        ):
            config = copy.deepcopy({**first, **config})
            _, output = await self.run_connect(config)
            self.assertEqual("Anyone whose message Ando delivers" in output, everyone)
            self.assertEqual("Only the member who connected" in output, not everyone)
        with self.assertRaisesRegex(SetupRequired, "must be a list"):
            await self.run_connect({**first, "platforms": extra("human")})

    async def test_says_to_remove_an_environment_override_first(self):
        _, output = await self.run_connect({})
        self.assertNotIn("from the environment", output)
        for name, value, who in (
            ("ANDO_ALLOW_ALL_USERS", "true", "Anyone whose message"),
            ("ANDO_ALLOWED_USERS", "*", "Anyone whose message"),
            ("ANDO_ALLOWED_USERS", "human", "Only the member who connected"),
        ):
            with patch.dict(os.environ, {name: value}):
                _, output = await self.run_connect({})
            self.assertIn(who, output)
            self.assertIn(f"remove {name} from the environment", output)

    async def test_malformed_allowed_users_stops_a_reconnect_before_it_changes_anything(self):
        first, _ = await self.run_connect({}, ando_tools=True)
        first["gateway"]["platforms"]["ando"]["extra"]["allowed_users"] = "human"
        rotated = dict(VALUE, api_key="rotated-private-key")
        with self.assertRaisesRegex(SetupRequired, "must be a list"):
            await self.run_connect(copy.deepcopy(first), rotated)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": VALUE["api_key"]})
        saved = json.loads((self.home / "ando/connection.json").read_text())
        self.assertEqual(saved["api_key"], VALUE["api_key"])
        self.assertFalse((self.home / "ando/connection-pending.json").exists())

    async def test_trust_defaults_to_untrusted_and_keeps_a_saved_server_as_is(self):
        first, output = await self.run_connect({}, ando_tools=True)
        self.assertEqual(first["mcp_servers"]["ando"]["trust"], "untrusted")
        self.assertIn(mcp_mount.ASKS, output)
        # 0.2.19 to 0.2.21 saved no trust, which Hermes reads as full.
        for before, says in (
            ({}, mcp_mount.RUNS),
            ({"trust": None}, mcp_mount.RUNS),
            ({"trust": "untrusted"}, mcp_mount.ASKS),
            ({"trust": "full"}, mcp_mount.RUNS),
        ):
            for flags in ({}, {"ando_tools": True}):
                config = copy.deepcopy(first)
                entry = config["mcp_servers"]["ando"]
                del entry["trust"]
                entry.update(before, spend_limit=0, enabled=False)
                saved, output = await self.run_connect(config, **flags)
                entry = saved["mcp_servers"]["ando"]
                self.assertEqual({k: v for k, v in entry.items() if k == "trust"}, before)
                self.assertIn(says, output)
                self.assertEqual((entry["spend_limit"], entry["enabled"]), (0, False))

    async def test_turns_tools_off_when_the_key_was_replaced(self):
        # Possibly with another agent's key: tools must not act as that agent.
        first, _ = await self.run_connect({}, ando_tools=True)
        self.assertTrue(
            mcp_mount.matches(
                first["gateway"]["platforms"]["ando"]["extra"]["ando_tools_key"],
                VALUE["api_key"],
            )
        )
        self.env.save("ANDO_API_KEY", "another-agents-key")
        saved, output = await self.run_connect(first)
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "another-agents-key"})
        self.assertIn("Ando tools turned off", output)
        self.assertNotIn("ando", saved.get("mcp_servers", {}))
        extra = saved["gateway"]["platforms"]["ando"]["extra"]
        self.assertNotIn("ando_tools", extra)
        self.assertNotIn("ando_tools_key", extra)

    async def test_keeps_ownership_when_saving_config_fails_after_rotation(self):
        first, _ = await self.run_connect({}, ando_tools=True)
        rotated = dict(VALUE, api_key="rotated-private-key")

        def fail(config):
            raise OSError("disk full")

        with (
            redirect_stdout(io.StringIO()),
            patch("sys.stdin", io.StringIO(json.dumps(rotated))),
            self.assertRaises(OSError),
        ):
            await connect(
                SimpleNamespace(invite_stdin=False, credential_stdin=True, name=None),
                self.home, copy.deepcopy(first), fail, self.env.helpers(),
            )
        # .env has the new key; config.yaml still records the old fingerprint.
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "rotated-private-key"})
        saved, _ = await self.run_connect(copy.deepcopy(first))
        self.assertTrue(
            mcp_mount.matches(
                saved["gateway"]["platforms"]["ando"]["extra"]["ando_tools_key"],
                "rotated-private-key",
            )
        )
        self.assertFalse((self.home / "ando" / mcp_mount.PENDING).exists())
        self.assertTrue(mcp_mount.remove(saved, self.home, self.env.helpers()))
        self.assertEqual(self.env.values, {})

    async def test_retry_rotates_its_key_after_an_interrupted_reconnect(self):
        first, _ = await self.run_connect({}, ando_tools=True)
        rotated = dict(VALUE, api_key="rotated-private-key")
        self.env.blocked = True
        with self.assertRaises(SetupRequired):
            await self.run_connect(copy.deepcopy(first), rotated)
        self.env.blocked = False
        # The saved credential is already the rotated one; .env still holds the old key.
        saved, output = await self.run_connect(copy.deepcopy(first))
        self.assertEqual(self.env.values, {"ANDO_API_KEY": "rotated-private-key"})
        self.assertIn("Ando tools are on", output)
        self.assertTrue(
            mcp_mount.matches(
                saved["gateway"]["platforms"]["ando"]["extra"]["ando_tools_key"],
                "rotated-private-key",
            )
        )

    def test_key_fingerprints_are_salted_and_never_hold_the_key(self):
        first = mcp_mount.fingerprint(VALUE["api_key"])
        second = mcp_mount.fingerprint(VALUE["api_key"])
        self.assertNotEqual(first, second)
        self.assertNotIn(VALUE["api_key"], first)
        for record in (first, second):
            self.assertTrue(mcp_mount.matches(record, VALUE["api_key"]))
            self.assertFalse(mcp_mount.matches(record, "another-key"))
        salt = first.split(":")[0]
        malformed = (
            None, True, "", "not-a-record", "zz:00", first + ":x",
            f"{salt}:{'é' * 32}", f"{salt}:{'0' * 31}", first.upper(),
        )
        for record in malformed:
            self.assertFalse(mcp_mount.matches(record, VALUE["api_key"]))

    def test_flags_are_exclusive_and_default_to_keep(self):
        parser = argparse.ArgumentParser()
        setup_parser(parser)
        self.assertIsNone(parser.parse_args(["connect"]).ando_tools)
        self.assertTrue(parser.parse_args(["connect", "--ando-tools"]).ando_tools)
        self.assertFalse(parser.parse_args(["connect", "--no-ando-tools"]).ando_tools)
        with redirect_stdout(io.StringIO()), patch("sys.stderr", io.StringIO()):
            with self.assertRaises(SystemExit):
                parser.parse_args(["connect", "--ando-tools", "--no-ando-tools"])


class FakeAndo(BaseHTTPRequestHandler):
    """A streamable-HTTP MCP server listing a setup tool and the receiver's tools."""

    tools = ("create_channel", "get_agent_inbox", "acknowledge_agent_inbox_item")
    seen = []

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(405)
        self.end_headers()

    do_DELETE = do_GET

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        params = body.get("params") or {}
        self.seen.append(
            (self.headers.get("authorization"), body.get("method"), params.get("name"))
        )
        if "id" not in body:
            self.send_response(202)
            self.end_headers()
            return
        method = body["method"]
        if method == "initialize":
            result = {
                "protocolVersion": params["protocolVersion"],
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "Ando", "version": "1"},
            }
        elif method == "tools/list":
            result = {
                "tools": [
                    {
                        "name": name,
                        "description": name,
                        "inputSchema": {"type": "object", "properties": {}},
                    }
                    for name in self.tools
                ]
            }
        elif method == "tools/call":
            text = json.dumps({"called": params["name"]})
            result = {"content": [{"type": "text", "text": text}]}
        else:
            result = {}
        payload = json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result})
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload.encode())


def hermes_function(name, modules):
    for module in modules:
        try:
            return getattr(importlib.import_module(module), name)
        except (ImportError, AttributeError):
            continue
    raise ImportError(name)


def call_as_gateway_turn(handle_function_call, answer):
    """Call create_channel from an Ando turn whose member gives `answer`; None
    is a turn nobody can answer. Returns the approval prompts and the result."""
    from gateway.session_context import clear_session_vars, set_session_vars
    from tools import approval
    from tools.approval import resolve_gateway_approval

    session, asked = "ando-session", []

    def notify(request):
        asked.append(request)
        threading.Thread(target=resolve_gateway_approval, args=(session, answer)).start()

    tokens = set_session_vars(platform="ando", session_key=session)
    if answer is not None:
        approval.register_gateway_notify(session, notify)
    try:
        return asked, json.loads(handle_function_call("mcp__ando__create_channel", {}))
    finally:
        approval.unregister_gateway_notify(session)
        clear_session_vars(tokens)


@unittest.skipUnless(
    os.environ.get("HERMES_SOURCE"),
    "Set HERMES_SOURCE to mount Ando tools through Hermes's MCP client",
)
class HermesMountTests(unittest.IsolatedAsyncioTestCase):
    async def test_hermes_model_lists_and_calls_ando_tools_through_the_mount(self):
        load_hermes_source()
        from hermes_cli.config import load_config, save_config, set_config_value

        self.enterContext(patch.dict(os.environ))
        os.environ.pop("ANDO_API_KEY", None)
        home = Path(self.enterContext(tempfile.TemporaryDirectory()))
        os.environ["HERMES_HOME"] = str(home)
        private_write(home / "ando/connection.json", VALUE)
        self.enterContext(patch("plugin.cli.preflight", lambda value: None))
        self.enterContext(patch("plugin.cli.AndoTransport", Transport))

        async def run(**flags):
            with redirect_stdout(io.StringIO()) as output:
                await connect(args(**flags), home, load_config(), save_config)
            return output.getvalue()

        await run(ando_tools=True)
        first = (home / "config.yaml").read_text()
        await run()
        self.assertEqual((home / "config.yaml").read_text(), first)
        self.assertIn("${ANDO_API_KEY}", first)
        self.assertNotIn(VALUE["api_key"], first)
        self.assertIn(f"ANDO_API_KEY={VALUE['api_key']}", (home / ".env").read_text())
        self.assertEqual(
            load_config()["mcp_servers"]["ando"]["headers"]["Authorization"],
            f"Bearer {VALUE['api_key']}",
        )

        server = ThreadingHTTPServer(("127.0.0.1", 0), FakeAndo)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        # Point the written entry at the fake Ando; nothing else changes.
        local = f"http://127.0.0.1:{server.server_port}/mcp"
        (home / "config.yaml").write_text(first.replace(VALUE["mcp_url"], local))
        discover = hermes_function(
            "discover_mcp_tools",
            ["tools.mcp", "tools.mcp.discovery", "tools.mcp_tool_discovery"],
        )
        shutdown = hermes_function(
            "shutdown_mcp_servers",
            ["tools.mcp", "tools.mcp.lifecycle", "tools.mcp_tool_lifecycle"],
        )
        from model_tools import handle_function_call

        FakeAndo.seen.clear()
        try:
            names = discover()
            self.assertEqual(
                [name for name in names if "ando" in name], ["mcp__ando__create_channel"]
            )
            # A new server asks the member before each call, and runs nothing until then.
            for answer in (None, "deny"):
                asked, result = call_as_gateway_turn(handle_function_call, answer)
                self.assertEqual(len(asked), 0 if answer is None else 1)
                self.assertIn("did not approve", result["error"])
            self.assertNotIn("tools/call", [method for _, method, _ in FakeAndo.seen])
            asked, result = call_as_gateway_turn(handle_function_call, "once")
            self.assertIn("create_channel", asked[0]["command"])
            self.assertEqual(json.loads(result["result"]), {"called": "create_channel"})
        finally:
            shutdown()

        # The command connect prints opts in to full trust, also where nobody can answer.
        command = f"{mcp_mount.TRUST_COMMAND} full".split()
        with redirect_stdout(io.StringIO()):
            set_config_value(*command[3:])
        config = (home / "config.yaml").read_text()
        self.assertIn("trust: full", config)
        self.assertIn("${ANDO_API_KEY}", config)
        self.assertNotIn(VALUE["api_key"], config)
        try:
            discover()
            for answer in (None, "deny"):
                asked, result = call_as_gateway_turn(handle_function_call, answer)
                self.assertEqual(asked, [])
                self.assertEqual(
                    json.loads(result["result"]), {"called": "create_channel"}
                )
        finally:
            shutdown()
        self.assertIn(
            (f"Bearer {VALUE['api_key']}", "tools/call", "create_channel"),
            FakeAndo.seen,
        )
        self.assertEqual(
            {header for header, _, _ in FakeAndo.seen}, {f"Bearer {VALUE['api_key']}"}
        )

        (home / "config.yaml").write_text(first)
        with redirect_stdout(io.StringIO()) as output:
            await execute(SimpleNamespace(operation="disconnect"))
        self.assertIn("Ando tools removed", output.getvalue())
        config = load_config()
        self.assertFalse(config["gateway"]["platforms"]["ando"]["enabled"])
        self.assertNotIn("ando", config.get("mcp_servers") or {})
        self.assertNotIn("ANDO_API_KEY", (home / ".env").read_text())
