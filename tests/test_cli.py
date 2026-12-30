"""Installed CLI preserves credentials and unrelated Hermes configuration."""

import asyncio
import copy
from contextlib import asynccontextmanager, redirect_stdout
import io
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugin.cli import connect, execute, receiving_test, run
from plugin.connection import read_connection, private_write
from plugin.protocol import SetupRequired, lock_acquired
from plugin.transport import CLIENT_INFO, ToolError
from test_invitation import VALUE


class Transport:
    fail = False

    def __init__(self, *args, **kwargs):
        pass

    @asynccontextmanager
    async def connected(self):
        if self.fail:
            raise OSError("unavailable")
        yield self

    async def call(self, name, args):
        if name == "get_current_identity":
            return {
                "identity": {
                    "identity_type": "agent",
                    "workspace_id": VALUE["workspace_id"],
                    "workspace_membership_id": VALUE["agent_membership_id"],
                }
            }
        return {
            "workspace": {"workspace_id": VALUE["workspace_id"]},
            "installed_by": {
                "workspace_membership_id": VALUE["connected_by_membership_id"]
            },
        }


def refusing(base, code, reason):
    """A transport whose credential works but whose workspace check is refused."""

    class Refusing(base):
        async def call(self, name, args):
            if name == "get_workspace_info":
                raise ToolError("Ando get_workspace_info failed", code, reason)
            return await super().call(name, args)

    return Refusing


class WorkspaceSetupTests(unittest.IsolatedAsyncioTestCase):
    async def connect_with(self, transport):
        with tempfile.TemporaryDirectory() as directory:
            home, saved, output = Path(directory), [], io.StringIO()
            error = None
            with (
                patch("plugin.cli.preflight"),
                patch("plugin.cli.AndoTransport", transport),
                patch("sys.stdin", io.StringIO(json.dumps(VALUE))),
                redirect_stdout(output),
            ):
                try:
                    await connect(
                        SimpleNamespace(invite_stdin=False, credential_stdin=True, name=None),
                        home, {}, lambda value: saved.append(copy.deepcopy(value)),
                    )
                except ToolError as exc:
                    error = exc
            stored = read_connection(home / "ando/connection.json")
        return saved, output.getvalue(), error, stored

    async def test_connect_finishes_while_the_workspace_is_still_being_set_up(self):
        saved, output, error, stored = await self.connect_with(
            refusing(Transport, "forbidden", "team_setup_required")
        )
        self.assertIsNone(error)
        ando = saved[0]["gateway"]["platforms"]["ando"]
        self.assertTrue(ando["enabled"])
        self.assertEqual(ando["extra"]["installer_id"], VALUE["connected_by_membership_id"])
        self.assertEqual(stored["api_key"], VALUE["api_key"])
        self.assertIn("still being set up in Ando", output)
        self.assertIn("After the workspace opens: Complete the invitation's", output)
        self.assertNotIn(VALUE["api_key"], output)

    async def test_connect_still_fails_on_any_other_workspace_refusal(self):
        for code, reason in (("forbidden", None), ("temporarily_unavailable", "overloaded")):
            saved, _, error, _ = await self.connect_with(refusing(Transport, code, reason))
            self.assertEqual(error.code, code)
            self.assertEqual(saved, [])


class ReplyOnlySetupTests(unittest.IsolatedAsyncioTestCase):
    async def test_connect_overrides_global_progress_without_changing_other_platforms(self):
        with tempfile.TemporaryDirectory() as directory:
            config = {"display": {
                "tool_progress": "all", "interim_assistant_messages": True,
                "platforms": {"telegram": {"tool_progress": "new"},
                              "ando": {"long_running_notifications": True}},
            }}
            saved = []
            with (
                patch("plugin.cli.preflight"),
                patch("plugin.cli.AndoTransport", Transport),
                patch("sys.stdin", io.StringIO(json.dumps(VALUE))),
                redirect_stdout(io.StringIO()),
            ):
                await connect(
                    SimpleNamespace(invite_stdin=False, credential_stdin=True, name=None),
                    Path(directory), config, lambda value: saved.append(copy.deepcopy(value)),
                )
            display = saved[0]["display"]
            self.assertEqual(display["tool_progress"], "all")
            self.assertTrue(display["interim_assistant_messages"])
            self.assertEqual(display["platforms"]["telegram"], {"tool_progress": "new"})
            self.assertEqual(display["platforms"]["ando"], {
                "tool_progress": "off", "interim_assistant_messages": False,
                "long_running_notifications": True,
            })


@unittest.skipUnless(
    os.environ.get("HERMES_SOURCE"),
    "Set HERMES_SOURCE for installed CLI dependency checks",
)
class CliTests(unittest.IsolatedAsyncioTestCase):
    async def test_import_resume_and_failure_preserve_identity_and_configuration(self):
        import json

        sys.path.insert(0, os.environ["HERMES_SOURCE"])
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            config = {
                "model": {"default": "existing"},
                "mcp_servers": {"other": {"url": "https://example.invalid/mcp"}},
            }
            original = copy.deepcopy(config)
            saved = []
            args = SimpleNamespace(invite_stdin=False, credential_stdin=True, name=None)
            output = io.StringIO()
            with (
                patch("plugin.cli.AndoTransport", Transport),
                patch("sys.stdin", io.StringIO(json.dumps(VALUE))),
                redirect_stdout(output),
            ):
                Transport.fail = True
                with self.assertRaises(OSError):
                    await connect(
                        args,
                        home,
                        config,
                        lambda value: saved.append(copy.deepcopy(value)),
                    )
                self.assertEqual(config, original)
                self.assertEqual(saved, [])
                stored = read_connection(home / "ando/connection.json")
                self.assertEqual(stored["api_key"], VALUE["api_key"])
                Transport.fail = False
                args.credential_stdin = False
                await connect(
                    args, home, config, lambda value: saved.append(copy.deepcopy(value))
                )
            self.assertEqual(config["model"], original["model"])
            self.assertEqual(config["mcp_servers"], original["mcp_servers"])
            self.assertEqual(
                config["gateway"]["platforms"]["ando"]["extra"]["membership_id"],
                VALUE["agent_membership_id"],
            )
            self.assertEqual(
                read_connection(home / "ando/connection.json")["receiver_id"],
                stored["receiver_id"],
            )
            self.assertEqual(
                config["gateway"]["platforms"]["ando"]["extra"]["allowed_users"],
                [VALUE["connected_by_membership_id"]],
            )
            self.assertIn("Only the member who connected this agent", output.getvalue())
            self.assertNotIn(VALUE["api_key"], output.getvalue())

    async def test_reconnect_preserves_saved_or_omitted_allowed_users(self):
        for configured in ([VALUE["connected_by_membership_id"]], [], ["*"], None):
            with tempfile.TemporaryDirectory() as directory:
                home = Path(directory)
                private_write(home / "ando/connection.json", VALUE)
                existing_extra = {
                    "workspace_id": VALUE["workspace_id"],
                    "membership_id": VALUE["agent_membership_id"],
                    "installer_id": VALUE["connected_by_membership_id"],
                }
                if configured is not None:
                    existing_extra["allowed_users"] = configured
                config = {
                    "gateway": {
                        "platforms": {
                            "ando": {
                                "enabled": True,
                                "extra": existing_extra,
                            }
                        }
                    }
                }
                saved = []
                with (
                    patch("plugin.cli.preflight", lambda value: None),
                    patch("plugin.cli.AndoTransport", Transport),
                    redirect_stdout(io.StringIO()),
                ):
                    await connect(
                        SimpleNamespace(invite_stdin=False, credential_stdin=False, name=None),
                        home, config, lambda value: saved.append(copy.deepcopy(value)),
                    )
                saved_extra = saved[0]["gateway"]["platforms"]["ando"]["extra"]
                if configured is None:
                    self.assertNotIn("allowed_users", saved_extra)
                else:
                    self.assertEqual(saved_extra["allowed_users"], configured)

    async def test_failed_reconnect_preserves_working_credential(self):
        import json

        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            path = home / "ando/connection.json"
            previous = dict(VALUE, receiver_id="12345678-1234-4234-8234-123456789012")
            private_write(path, previous)
            replacement = dict(VALUE, api_key="replacement-key")
            config = {
                "gateway": {
                    "platforms": {
                        "ando": {
                            "enabled": True,
                            "extra": {
                                "workspace_id": VALUE["workspace_id"],
                                "membership_id": VALUE["agent_membership_id"],
                                "allowed_users": [],
                                "allowed_conversations": ["conversation-1"],
                            },
                        }
                    }
                }
            }
            saved = []
            args = SimpleNamespace(invite_stdin=False, credential_stdin=True, name=None)
            with (
                patch("plugin.cli.preflight", lambda value: None),
                patch("plugin.cli.AndoTransport", Transport),
                patch("sys.stdin", io.StringIO(json.dumps(replacement))),
                patch.object(Transport, "fail", True),
            ):
                with self.assertRaises(OSError):
                    await connect(args, home, config, lambda value: self.fail("saved config"))
            self.assertEqual(read_connection(path), previous)
            pending = path.with_name("connection-pending.json")
            self.assertEqual(read_connection(pending)["api_key"], replacement["api_key"])
            self.assertEqual(pending.stat().st_mode & 0o777, 0o600)
            args.credential_stdin = False
            with (
                patch("plugin.cli.preflight", lambda value: None),
                patch("plugin.cli.AndoTransport", Transport),
                patch("sys.stdin", io.StringIO(json.dumps(replacement))),
                redirect_stdout(io.StringIO()),
            ):
                await connect(args, home, config, lambda value: saved.append(copy.deepcopy(value)))
            stored = read_connection(path)
            self.assertFalse(pending.exists())
            self.assertEqual(stored["api_key"], replacement["api_key"])
            self.assertEqual(stored["receiver_id"], previous["receiver_id"])
            self.assertEqual(len(saved), 1)
            extra = saved[0]["gateway"]["platforms"]["ando"]["extra"]
            self.assertEqual(extra["allowed_users"], [])
            self.assertEqual(extra["allowed_conversations"], ["conversation-1"])

    async def test_repeated_import_retains_prior_pending_credential(self):
        import json

        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            path = home / "ando/connection.json"
            private_write(path, VALUE)
            pending = path.with_name("connection-pending.json")
            first = dict(VALUE, api_key="first-rotated-key")
            private_write(pending, first)
            args = SimpleNamespace(invite_stdin=False, credential_stdin=True, name=None)
            with (
                patch("plugin.cli.AndoTransport", Transport),
                patch("sys.stdin", io.StringIO(json.dumps(dict(VALUE, api_key="bad-key")))),
                patch.object(Transport, "fail", True),
            ):
                with self.assertRaises(OSError):
                    await connect(args, home, {}, lambda value: self.fail("saved config"))
            backups = list(path.parent.glob("connection-recovery-*.json"))
            self.assertEqual(len(backups), 1)
            self.assertEqual(read_connection(backups[0]), first)
            self.assertEqual(backups[0].stat().st_mode & 0o777, 0o600)
            self.assertEqual(read_connection(path), VALUE)

    async def test_verified_invitation_clears_stale_pending_import(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            path = home / "ando/connection.json"
            private_write(path, VALUE)
            pending = path.with_name("connection-pending.json")
            private_write(pending, dict(VALUE, api_key="stale-key"))
            args = SimpleNamespace(invite_stdin=True, credential_stdin=False, name=None)
            with (
                patch("plugin.cli.AndoTransport", Transport),
                patch("plugin.cli.redeem_invitation", AsyncMock(return_value=VALUE)),
                patch("sys.stdin", io.StringIO("https://agents.ando.so/invite")),
                redirect_stdout(io.StringIO()),
            ):
                await connect(args, home, {}, lambda value: None)
            self.assertFalse(pending.exists())
            self.assertEqual(read_connection(path), VALUE)


class Socket:
    def __init__(self, frames):
        self.frames = [json.dumps(frame) for frame in frames]
        self.sent = []

    async def recv(self):
        if not self.frames:
            await asyncio.sleep(3600)
        return self.frames.pop(0)

    async def send(self, value):
        self.sent.append(value)


class TestTransport(Transport):
    inbox = []
    later_inbox = []
    receiving_method = None

    async def call(self, name, args):
        if name == "get_agent_inbox":
            if args["scope"] != "direct":
                return {"items": [], "page": {"has_more": False}}
            if "cursor" in args:
                return {"items": self.later_inbox, "page": {"has_more": False}}
            more = bool(self.later_inbox)
            page = {"has_more": more, "next_cursor": "page-2" if more else None}
            return {"items": self.inbox, "page": page}
        result = await super().call(name, args)
        if name == "get_workspace_info" and self.receiving_method:
            result["delivery"] = {"receiving": {"configured_method": self.receiving_method}}
        return result

    async def ticket(self, cursor):
        assert cursor is None
        return {"url": "wss://realtime.ando.so/socket"}


def message_event(author):
    return {
        "type": "event",
        "envelope_id": "envelope",
        "payload": {
            "id": "event",
            "type": "message.created",
            "workspace_id": VALUE["workspace_id"],
            "data": {
                "object": {
                    "id": "message",
                    "conversation_id": "conversation",
                    "authorWorkspaceMembershipId": author,
                }
            },
        },
    }


@unittest.skipUnless(
    os.environ.get("HERMES_SOURCE"),
    "Set HERMES_SOURCE for installed CLI dependency checks",
)
class ReceivingTestCommand(unittest.IsolatedAsyncioTestCase):
    CONFIG = {
        "display": {"platforms": {"ando": {
            "tool_progress": "off", "interim_assistant_messages": False,
        }}},
        "gateway": {
            "platforms": {
                "ando": {"enabled": True, "extra": {"credential_mode": "invitation"}}
            }
        }
    }

    def setUp(self):
        sys.path.insert(0, os.environ["HERMES_SOURCE"])
        TestTransport.inbox = []
        TestTransport.later_inbox = []
        TestTransport.receiving_method = None

    async def run_test(
        self, socket, *, wait=0, lock=(True, None), env=None, home=Path("/nonexistent")
    ):
        @asynccontextmanager
        async def connect(*args, **kwargs):
            yield socket

        output = io.StringIO()
        exit_code = 0
        with (
            patch("plugin.cli.AndoTransport", TestTransport),
            patch("plugin.cli.profile_home", return_value=home),
            patch("plugin.cli.preflight", lambda config: None),
            patch("gateway.status.acquire_scoped_lock", return_value=lock),
            patch("plugin.cli.release_scoped_lock") as release,
            patch.dict(os.environ, env or {}, clear=False),
            redirect_stdout(output),
        ):
            try:
                await receiving_test(
                    SimpleNamespace(wait=wait),
                    self.CONFIG,
                    VALUE,
                    socket_connect=connect,
                )
            except SystemExit as exc:
                exit_code = exc.code
        return output.getvalue(), exit_code, release

    async def test_waits_for_a_real_message_without_acknowledging_it(self):
        socket = Socket(
            [{"type": "hello"}, message_event(VALUE["agent_membership_id"]),
             message_event("human")]
        )
        output, code, release = await self.run_test(socket, wait=5)
        self.assertEqual(code, 0)
        self.assertIn("✓ Message message arrived over Realtime", output)
        self.assertEqual(socket.sent, [])
        release.assert_called_once()

    async def test_reports_relay_and_unanswerable_inbox_items(self):
        TestTransport.inbox = [
            {"type": "direct_message", "recovery": {"tool": "get_message"}},
            {"type": "reply", "recovery": {"tool": "future_tool"}},
        ]
        output, code, _ = await self.run_test(
            Socket([{"type": "hello"}]),
            env={"GATEWAY_RELAY_URL": "https://relay.invalid"},
        )
        self.assertEqual(code, 1)
        self.assertIn("GATEWAY_RELAY_ALLOW_DIRECT_PLATFORMS=true", output)
        self.assertIn("2 message item(s) waiting, 1 this plugin can't answer", output)

    async def test_counts_waiting_items_on_later_inbox_pages(self):
        TestTransport.inbox = [{"type": "direct_message"}]
        TestTransport.later_inbox = [{"type": "notice", "recovery": {"tool": "future_tool"}}]
        output, code, _ = await self.run_test(Socket([{"type": "hello"}]))
        self.assertEqual(code, 1)
        self.assertIn("2 message item(s) waiting, 1 this plugin can't answer", output)

    async def test_excludes_read_items_and_reaction_notices_from_waiting_count(self):
        TestTransport.inbox = [
            {"type": "direct_message", "handling_state": "unhandled"},
            {"type": "notice", "handling_state": "read"},
            {
                "event_id": f"inbox_item:{VALUE['agent_membership_id']}:reaction:msg-1",
                "type": "notice",
                "handling_state": "unhandled",
            },
        ]
        output, code, _ = await self.run_test(Socket([{"type": "hello"}]))
        self.assertEqual(code, 0)
        self.assertIn("1 message item(s) waiting", output)

    async def test_reports_an_https_receiver_the_gateway_would_refuse(self):
        TestTransport.receiving_method = "https"
        output, code, _ = await self.run_test(Socket([{"type": "hello"}]))
        self.assertEqual(code, 1)
        self.assertIn("✗ Ando sends this agent's messages over WebSocket", output)

    async def test_reports_a_workspace_that_has_not_opened(self):
        held = refusing(TestTransport, "forbidden", "team_setup_required")
        held.ticket = AsyncMock(side_effect=AssertionError("Ando refuses this ticket"))
        with patch(f"{__name__}.TestTransport", held):
            output, code, release = await self.run_test(Socket([]))
        self.assertEqual(code, 1)
        self.assertIn("✗ This workspace is still being set up in Ando", output)
        self.assertNotIn("over WebSocket", output)
        release.assert_called_once()

    async def run_against_gateway(self, loaded, *, recorded_by=1):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            if loaded:
                private_write(
                    home / "ando" / f"{VALUE['agent_membership_id']}.receiver.json",
                    {"plugin_version": loaded, "pid": recorded_by},
                )
            socket = Socket([{"type": "hello"}])
            output, code, release = await self.run_test(
                socket, lock=(False, {"pid": 1}), home=home
            )
        self.assertIn("The gateway is running this receiver", output)
        self.assertEqual(len(socket.frames), 1)
        release.assert_not_called()
        return output, code

    async def test_leaves_realtime_to_a_running_gateway(self):
        output, code = await self.run_against_gateway(CLIENT_INFO["version"])
        self.assertEqual(code, 0)
        self.assertIn(f"✓ The running gateway loaded plugin {CLIENT_INFO['version']}", output)

    async def test_reports_a_gateway_still_running_the_previous_plugin(self):
        output, code = await self.run_against_gateway("0.2.17")
        self.assertEqual(code, 1)
        self.assertIn(
            f"✗ The running gateway loaded plugin 0.2.17, not the installed "
            f"{CLIENT_INFO['version']}; restart the gateway",
            output,
        )

    async def test_reports_a_gateway_from_before_version_records(self):
        output, code = await self.run_against_gateway(None)
        self.assertEqual(code, 1)
        self.assertIn("✗ Could not confirm which plugin version the running gateway loaded", output)

    async def test_needs_the_lock_owner_pid_to_confirm_a_version(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            private_write(
                home / "ando" / f"{VALUE['agent_membership_id']}.receiver.json",
                {"plugin_version": CLIENT_INFO["version"], "pid": 1},
            )
            output, code, _ = await self.run_test(
                Socket([{"type": "hello"}]), lock=False, home=home
            )
        self.assertEqual(code, 1)
        self.assertIn("✗ Could not confirm which plugin version the running gateway loaded", output)

    async def test_ignores_a_version_recorded_by_an_earlier_gateway(self):
        output, code = await self.run_against_gateway(
            CLIENT_INFO["version"], recorded_by=2
        )
        self.assertEqual(code, 1)
        self.assertIn("✗ Could not confirm which plugin version the running gateway loaded", output)

    async def test_missing_subscription_confirmation_fails(self):
        with patch("plugin.cli.HELLO_TIMEOUT_SECONDS", 0.01):
            output, code, _ = await self.run_test(Socket([]))
        self.assertEqual(code, 1)
        self.assertIn("never confirmed the subscription", output)


    async def test_refuses_a_config_naming_another_agent(self):
        config = copy.deepcopy(self.CONFIG)
        config["gateway"]["platforms"]["ando"]["extra"].update(
            workspace_id=VALUE["workspace_id"], membership_id="another-agent"
        )
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            private_write(home / "ando" / "connection.json", VALUE)
            with (
                patch("plugin.cli.profile_home", return_value=home),
                patch("hermes_cli.config.load_config", return_value=config),
                patch("plugin.cli.receiving_test") as test,
            ):
                with self.assertRaisesRegex(SetupRequired, "different Ando agents"):
                    await execute(SimpleNamespace(operation="test", wait=0))
        test.assert_not_called()


class LockResult(unittest.TestCase):
    def test_reads_tuple_and_bool_results(self):
        self.assertFalse(lock_acquired((False, {"pid": 1})))
        self.assertTrue(lock_acquired((True, None)))
        self.assertTrue(lock_acquired(True))


class UnexpectedFailure(unittest.TestCase):
    def test_names_the_error_class_without_its_message(self):
        async def fail(args):
            raise ModuleNotFoundError("No module named 'secret-bearing detail'")

        with (
            patch("plugin.cli.execute", fail),
            patch("sys.stderr", io.StringIO()) as stderr,
        ):
            with self.assertRaises(SystemExit):
                run(SimpleNamespace(operation="status"))
        self.assertIn("could not finish (ModuleNotFoundError)", stderr.getvalue())
        self.assertNotIn("secret-bearing", stderr.getvalue())


class RecoverCommand(unittest.IsolatedAsyncioTestCase):
    async def test_recover_converts_retry_after_review_value_error_to_setup_required(self):
        import types

        config = {
            "gateway": {
                "platforms": {
                    "ando": {
                        "extra": {
                            "workspace_id": "workspace",
                            "membership_id": "agent",
                        }
                    }
                }
            }
        }
        hermes_cli = types.ModuleType("hermes_cli")
        hermes_cli_config = types.ModuleType("hermes_cli.config")
        hermes_cli_config.load_config = lambda: config
        hermes_cli_config.save_config = lambda _cfg: None
        gateway = types.ModuleType("gateway")
        gateway_status = types.ModuleType("gateway.status")
        gateway_status.acquire_scoped_lock = lambda *_args: True
        gateway_status.release_scoped_lock = lambda *_args: None
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            with (
                patch.dict(
                    sys.modules,
                    {
                        "hermes_cli": hermes_cli,
                        "hermes_cli.config": hermes_cli_config,
                        "gateway": gateway,
                        "gateway.status": gateway_status,
                    },
                ),
                patch("plugin.cli.profile_home", return_value=home),
                patch("plugin.cli.release_scoped_lock") as release,
            ):
                with self.assertRaisesRegex(
                    SetupRequired, "without a prepared reply"
                ):
                    await execute(
                        SimpleNamespace(operation="recover", event_id="missing-event")
                    )
        release.assert_called_once_with("ando", "workspace:agent")


@unittest.skipUnless(
    os.environ.get("HERMES_SOURCE"),
    "Set HERMES_SOURCE for installed CLI dependency checks",
)
class RecoverScript(unittest.TestCase):
    def test_refuses_while_the_gateway_holds_the_receiver(self):
        sys.path.insert(0, os.environ["HERMES_SOURCE"])
        import recover

        argv = [
            "recover.py", "event-1",
            "--workspace-id", "00000000-0000-4000-8000-000000000001",
            "--membership-id", "00000000-0000-4000-8000-000000000002",
            "--previous-effects-reviewed",
        ]
        with (
            patch.object(sys, "argv", argv),
            patch("gateway.status.acquire_scoped_lock", return_value=(False, {"pid": 1})),
            patch("recover.release_scoped_lock") as release,
            patch("recover.DeliveryState") as state,
            redirect_stdout(io.StringIO()),
            patch("sys.stderr", io.StringIO()) as stderr,
        ):
            with self.assertRaises(SystemExit):
                recover.main()
        self.assertIn("Stop the Ando gateway", stderr.getvalue())
        state.assert_not_called()
        release.assert_not_called()
