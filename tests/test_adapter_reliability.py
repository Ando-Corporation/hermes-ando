import asyncio
import importlib
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def _stub_hermes_modules(hermes_home, *, cache_image_from_url=None, acquire_lock=None, release_lock=None):
    gateway = types.ModuleType("gateway")
    gateway_config = types.ModuleType("gateway.config")
    gateway_config.Platform = str

    gateway_platforms = types.ModuleType("gateway.platforms")
    gateway_platforms_base = types.ModuleType("gateway.platforms.base")

    class BasePlatformAdapter:
        def __init__(self, config, platform):
            self.config = config
            self.platform = platform
            self._session_tasks = {}
            self.fatal_errors = []
            self.connected = False

        def _set_fatal_error(self, code, message, retryable=False):
            self.fatal_errors.append((code, message, retryable))

        def _mark_connected(self):
            self.connected = True

        def _mark_disconnected(self):
            self.connected = False

    gateway_platforms_base.BasePlatformAdapter = BasePlatformAdapter
    gateway_platforms_base.SendResult = types.SimpleNamespace
    if cache_image_from_url is not None:
        gateway_platforms_base.cache_image_from_url = cache_image_from_url

    gateway_platforms_event = types.ModuleType("gateway.platforms.event")
    gateway_platforms_event.MessageEvent = dict
    gateway_platforms_event.MessageType = types.SimpleNamespace(TEXT="text")
    gateway_platforms_event.ProcessingOutcome = types.SimpleNamespace(SUCCESS="ok")

    gateway_session = types.ModuleType("gateway.session")
    gateway_session.SessionSource = dict

    gateway_status = types.ModuleType("gateway.status")
    gateway_status.acquire_scoped_lock = acquire_lock or (lambda *_args: True)
    gateway_status.release_scoped_lock = release_lock or (lambda *_args: None)

    gateway_display_config = types.ModuleType("gateway.display_config")
    gateway_display_config.resolve_display_setting = lambda cfg, platform, key: (
        cfg.get("display", {}).get("platforms", {}).get(platform, {}).get(key)
    )

    hermes_cli = types.ModuleType("hermes_cli")
    hermes_cli_config = types.ModuleType("hermes_cli.config")
    hermes_cli_config.load_config = lambda: {
        "display": {
            "platforms": {
                "ando": {
                    "tool_progress": "off",
                    "interim_assistant_messages": False,
                }
            }
        }
    }

    hermes_constants = types.ModuleType("hermes_constants")
    hermes_constants.get_hermes_home = lambda: str(hermes_home)

    return {
        "gateway": gateway,
        "gateway.config": gateway_config,
        "gateway.platforms": gateway_platforms,
        "gateway.platforms.base": gateway_platforms_base,
        "gateway.platforms.event": gateway_platforms_event,
        "gateway.session": gateway_session,
        "gateway.status": gateway_status,
        "gateway.display_config": gateway_display_config,
        "hermes_cli": hermes_cli,
        "hermes_cli.config": hermes_cli_config,
        "hermes_constants": hermes_constants,
    }


class AdapterReliabilityTests(unittest.IsolatedAsyncioTestCase):
    def test_invitation_error_handling_does_not_need_hermes_oauth(self):
        from plugin.protocol import SetupRequired

        with tempfile.TemporaryDirectory() as tmp:
            stubs = _stub_hermes_modules(Path(tmp))
            stubs.update({"tools.mcp_oauth": None, "tools.mcp_oauth_manager": None})
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                try:
                    adapter_mod = importlib.import_module("plugin.adapter")
                    # Dependency availability remains an actual import check.
                    mcp_pkg = types.ModuleType("mcp")
                    mcp_client_pkg = types.ModuleType("mcp.client")
                    mcp_streamable = types.ModuleType("mcp.client.streamable_http")
                    ws_pkg = types.ModuleType("websockets")
                    ws_asyncio_pkg = types.ModuleType("websockets.asyncio")
                    ws_client = types.ModuleType("websockets.asyncio.client")
                    with patch.dict(sys.modules, {
                        "mcp": mcp_pkg,
                        "mcp.client": mcp_client_pkg,
                        "mcp.client.streamable_http": mcp_streamable,
                        "websockets": ws_pkg,
                        "websockets.asyncio": ws_asyncio_pkg,
                        "websockets.asyncio.client": ws_client,
                        "httpx2": types.ModuleType("httpx2"),
                    }):
                        self.assertTrue(adapter_mod.check_requirements())
                        with patch.dict(sys.modules, {"httpx2": None}):
                            self.assertFalse(adapter_mod.check_requirements())
                    error = SetupRequired("Invitation revoked")
                    self.assertIs(adapter_mod.AndoAdapter._permanent(error), error)
                    wrapped = ExceptionGroup("connection failed", [error])
                    self.assertIs(adapter_mod.AndoAdapter._permanent(wrapped), error)
                    self.assertIsNone(adapter_mod.AndoAdapter._permanent(OSError("offline")))
                finally:
                    sys.modules.pop("plugin.adapter", None)

    async def test_connect_releases_scoped_lock_and_sets_fatal_error_when_delivery_state_fails(
        self,
    ):
        from plugin.state import DeliveryState

        released = []
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            # Pre-populate the sqlite file with a different workspace identity so DeliveryState raises ValueError.
            db_path = home / "ando" / "agent.sqlite3"
            state = DeliveryState(db_path, "other-workspace", "agent")
            state.close()

            stubs = _stub_hermes_modules(
                home,
                acquire_lock=lambda *_args: True,
                release_lock=lambda platform, key: released.append((platform, key)),
            )
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                config = types.SimpleNamespace(
                    extra={
                        "credential_mode": "invitation",
                        "workspace_id": "workspace",
                        "membership_id": "agent",
                        "installer_id": "human",
                    }
                )
                adapter = adapter_mod.AndoAdapter(config)
                ok = await adapter.connect()
                sys.modules.pop("plugin.adapter", None)

        self.assertFalse(ok)
        self.assertEqual(released, [("ando", "workspace:agent")])
        self.assertEqual(len(adapter.fatal_errors), 1)
        self.assertEqual(adapter.fatal_errors[0][0], "setup_required")
        self.assertIn("different agent", adapter.fatal_errors[0][1])

    async def test_receiving_starts_by_itself_once_the_workspace_opens(self):
        from contextlib import asynccontextmanager

        from plugin.transport import ToolError

        checks = []
        opens_after = 2

        class Transport:
            connection = {"receiver_id": "receiver"}

            def __init__(self, *_args, **_kwargs):
                pass

            @asynccontextmanager
            async def connected(self):
                yield self

            async def call(self, name, _arguments):
                if name == "get_current_identity":
                    return {"identity": {
                        "identity_type": "agent",
                        "workspace_id": "workspace",
                        "workspace_membership_id": "agent",
                    }}
                checks.append(name)
                if len(checks) <= opens_after:
                    raise ToolError("refused", "forbidden", "team_setup_required")
                return {
                    "workspace": {"workspace_id": "workspace"},
                    "installed_by": {"workspace_membership_id": "human"},
                }

        async def receive(_transport, _state, _recovery, on_connected):
            on_connected()
            await asyncio.Event().wait()

        real_sleep, real_wait_for = asyncio.sleep, asyncio.wait_for
        with tempfile.TemporaryDirectory() as tmp:
            stubs = _stub_hermes_modules(
                Path(tmp), acquire_lock=lambda *_args: True, release_lock=lambda *_args: None
            )
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                adapter = adapter_mod.AndoAdapter(types.SimpleNamespace(
                    extra={
                        "credential_mode": "invitation",
                        "workspace_id": "workspace",
                        "membership_id": "agent",
                        "installer_id": "human",
                    }
                ))
                with (
                    patch.object(adapter_mod, "AndoTransport", Transport),
                    patch.object(adapter_mod, "receive_inbox", receive),
                    patch("plugin.connection.read_connection", return_value={}),
                    patch.object(adapter_mod.asyncio, "sleep", lambda _delay: real_sleep(0)),
                    self.assertLogs(adapter_mod.logger, "INFO") as logs,
                ):
                    self.assertTrue(await adapter.connect())
                    await adapter.disconnect()
                    self.assertEqual(len(checks), 3)

                    # A longer setup outlasts connect's startup deadline. No
                    # fatal error means Hermes queues the platform and calls
                    # connect again, which must work once the workspace opens.
                    opens_after = float("inf")
                    with patch.object(
                        adapter_mod.asyncio, "wait_for",
                        lambda waiting, _timeout: real_wait_for(waiting, 0.05),
                    ):
                        self.assertFalse(await adapter.connect())
                    self.assertEqual(adapter.fatal_errors, [])
                    opens_after = 0
                    self.assertTrue(await adapter.connect(is_reconnect=True))
                    await adapter.disconnect()
                sys.modules.pop("plugin.adapter", None)
        self.assertEqual(adapter.fatal_errors, [])
        self.assertIn("still being set up", logs.output[0])

    async def test_connect_records_the_plugin_version_this_gateway_loaded(self):
        import json

        from plugin.transport import CLIENT_INFO

        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp)
            stubs = _stub_hermes_modules(
                home, acquire_lock=lambda *_args: True, release_lock=lambda *_args: None
            )
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")

                async def ready(self):
                    self._ready.set_result(True)
                    await asyncio.Event().wait()

                config = types.SimpleNamespace(
                    extra={
                        "credential_mode": "invitation",
                        "workspace_id": "workspace",
                        "membership_id": "agent",
                        "installer_id": "human",
                    }
                )
                adapter = adapter_mod.AndoAdapter(config)
                with patch.object(adapter_mod.AndoAdapter, "_run", ready):
                    self.assertTrue(await adapter.connect())
                await adapter.disconnect()
                sys.modules.pop("plugin.adapter", None)
            marker = json.loads((home / "ando" / "agent.receiver.json").read_text())
        self.assertEqual(
            marker, {"plugin_version": CLIENT_INFO["version"], "pid": os.getpid()}
        )

    async def test_local_image_handles_file_localhost_non_local_host_and_url_fragments(
        self,
    ):
        cache_mock = AsyncMock(return_value="/tmp/cached.png")
        with tempfile.TemporaryDirectory() as tmp:
            stubs = _stub_hermes_modules(Path(tmp), cache_image_from_url=cache_mock)
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                self.assertEqual(
                    await adapter_mod._local_image("file://localhost/tmp/pic%201.png"),
                    "/tmp/pic 1.png",
                )
                self.assertEqual(
                    await adapter_mod._local_image("file:///tmp/pic.png"),
                    "/tmp/pic.png",
                )
                self.assertIsNone(
                    await adapter_mod._local_image("file://remote-host/share/pic.png")
                )
                result = await adapter_mod._local_image(
                    "https://example.com/assets/photo.webp?size=lg#preview"
                )
                self.assertEqual(result, "/tmp/cached.png")
                cache_mock.assert_awaited_once_with(
                    "https://example.com/assets/photo.webp?size=lg#preview",
                    ".webp",
                )
                self.assertIsNone(
                    await adapter_mod._local_image("https://[bad/image.png")
                )
                sys.modules.pop("plugin.adapter", None)

    async def test_send_multiple_images_continues_past_malformed_url_and_warns(self):
        with tempfile.TemporaryDirectory() as tmp:
            stubs = _stub_hermes_modules(Path(tmp))
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                config = types.SimpleNamespace(extra={})
                adapter = adapter_mod.AndoAdapter(config)
                sent_batches = []
                warnings = []

                async def fake_send_files(chat_id, paths, caption=None):
                    sent_batches.append((chat_id, paths, caption))
                    return types.SimpleNamespace(success=True, message_id="msg-1")

                async def fake_warn(chat_id, count, metadata):
                    warnings.append((chat_id, count, metadata))

                adapter._send_files = fake_send_files
                adapter._warn_images_missing = fake_warn
                result = await adapter.send_multiple_images(
                    "chat-1",
                    [
                        ("https://[bad/image.png", "broken"),
                        ("file:///tmp/valid.png", "valid"),
                    ],
                )
                sys.modules.pop("plugin.adapter", None)

        self.assertTrue(result.success)
        self.assertEqual(sent_batches, [("chat-1", [("/tmp/valid.png", None)], "valid")])
        self.assertEqual(warnings, [("chat-1", 1, None)])

    async def test_standalone_refuses_media_and_missing_config_before_connecting(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(sys.modules, _stub_hermes_modules(Path(tmp))):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                pconfig = types.SimpleNamespace(extra={
                    "credential_mode": "invitation", "workspace_id": "workspace",
                    "membership_id": "agent", "installer_id": "human",
                })
                with patch.object(adapter_mod, "AndoTransport") as transport:
                    with_media = await adapter_mod.standalone_send(
                        pconfig, "channel", "Report", media_files=[("/tmp/chart.png", False)]
                    )
                    unconfigured = await adapter_mod.standalone_send(
                        types.SimpleNamespace(extra={}), "channel", "Report"
                    )
                    transport.assert_not_called()
                sys.modules.pop("plugin.adapter", None)
        self.assertIn("text only", with_media["error"])
        self.assertIn("not configured", unconfigured["error"])

    def test_register_wires_standalone_sender_fn_when_supported(self):
        import dataclasses

        @dataclasses.dataclass
        class EntryWithStandalone:
            display_tier: str = "low"
            standalone_sender_fn: object = None
            parse_target_ref_fn: object = None

        @dataclasses.dataclass
        class LegacyEntry:
            display_tier: str = "low"

        with tempfile.TemporaryDirectory() as tmp:
            stubs = _stub_hermes_modules(Path(tmp))
            reg_mod = types.ModuleType("gateway.platform_registry")
            reg_mod.PlatformEntry = EntryWithStandalone
            stubs["gateway.platform_registry"] = reg_mod
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                recorded = []
                ctx = types.SimpleNamespace(
                    register_platform=lambda **kw: recorded.append(kw)
                )
                adapter_mod.register(ctx)
                self.assertIs(
                    recorded[0].get("standalone_sender_fn"),
                    adapter_mod.standalone_send,
                )
                self.assertIs(recorded[0]["parse_target_ref_fn"], adapter_mod.parse_send_target)
                reg_mod.PlatformEntry = LegacyEntry
                adapter_mod.register(ctx)
                self.assertNotIn("standalone_sender_fn", recorded[1])
                self.assertNotIn("parse_target_ref_fn", recorded[1])
                sys.modules.pop("plugin.adapter", None)

    async def test_send_and_status_log_tool_error_reason(self):
        from plugin.transport import ToolError

        with tempfile.TemporaryDirectory() as tmp:
            stubs = _stub_hermes_modules(Path(tmp))
            with patch.dict(sys.modules, stubs):
                sys.modules.pop("plugin.adapter", None)
                adapter_mod = importlib.import_module("plugin.adapter")
                adapter = adapter_mod.AndoAdapter(types.SimpleNamespace(extra={}))

                class FailingDelivery:
                    active = None

                    async def send_status(self, *_args, **_kwargs):
                        raise ToolError("Held", "conflict", "newer_thread_messages")

                adapter._delivery = FailingDelivery()
                with self.assertLogs(adapter_mod.logger, "WARNING") as logs:
                    send_result = await adapter.send(
                        "chat-1", "Approve?", metadata={"is_approval_prompt": True}
                    )
                    status_result = await adapter.send_or_update_status(
                        "chat-1", "beat", "Working..."
                    )
                sys.modules.pop("plugin.adapter", None)

        self.assertFalse(send_result.success)
        self.assertIn("newer_thread_messages", send_result.error)
        self.assertFalse(status_result.success)
        self.assertIn("newer_thread_messages", status_result.error)
        self.assertTrue(any("newer_thread_messages" in line for line in logs.output))
        self.assertEqual(len(logs.output), 2)


if __name__ == "__main__":
    unittest.main()
