"""Real Hermes registry -> standalone sender -> MCP, with controlled HTTP only."""

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugin.connection import private_write
from test_invitation import VALUE

WORKSPACE = "00000000-0000-4000-8000-000000000001"
CHAT = "00000000-0000-4000-8000-000000000002"
THREAD = "00000000-0000-4000-8000-000000000003"


@unittest.skipUnless(os.environ.get("HERMES_SOURCE"), "Set HERMES_SOURCE for standalone dispatch tests")
class StandaloneContractTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        sys.path.insert(0, os.environ["HERMES_SOURCE"])
        from gateway.config import PlatformConfig
        from gateway.platform_registry import PlatformEntry, platform_registry
        from plugin.adapter import register
        from tools import send_message_tool
        from tools.mcp_tool import sdk_httpx

        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.enterContext(patch.dict(os.environ, {"HERMES_HOME": self.tmp.name}))
        private_write(Path(self.tmp.name) / "ando" / "connection.json", {**VALUE, "workspace_id": WORKSPACE})
        register(SimpleNamespace(register_platform=lambda **kw: platform_registry.register(PlatformEntry(**kw))))
        self.config = PlatformConfig(enabled=True, extra={
            "credential_mode": "invitation",
            "workspace_id": WORKSPACE,
            "membership_id": VALUE["agent_membership_id"],
            "installer_id": VALUE["connected_by_membership_id"],
            "allowed_conversations": [CHAT],
        })
        self.calls = []
        self.identity = {
            "identity_type": "agent", "workspace_id": WORKSPACE,
            "workspace_membership_id": VALUE["agent_membership_id"],
        }
        self.installer = VALUE["connected_by_membership_id"]
        self.httpx = sdk_httpx()
        real_client = self.httpx.AsyncClient
        self.enterContext(patch.object(self.httpx, "AsyncClient", side_effect=lambda **kw:
            real_client(**kw, transport=self.httpx.MockTransport(self.handle))))
        self.enterContext(patch.object(send_message_tool, "_live_adapter", return_value=(None, None)))
        self.send = send_message_tool._send_via_adapter

    async def handle(self, request):
        self.assertEqual(str(request.url), VALUE["mcp_url"])
        self.assertEqual(request.headers["authorization"], "Bearer " + VALUE["api_key"])
        if request.method in {"GET", "DELETE"}:
            return self.httpx.Response(405)
        body = json.loads(request.content)
        if "id" not in body:
            return self.httpx.Response(202)
        if body["method"] == "initialize":
            result = {"protocolVersion": body["params"]["protocolVersion"],
                      "capabilities": {"tools": {}},
                      "serverInfo": {"name": "Ando fixture", "version": "1"}}
        elif body["method"] == "tools/list":
            result = {"tools": []}
        else:
            self.assertEqual(body["method"], "tools/call")
            name, args = body["params"]["name"], body["params"]["arguments"]
            self.calls.append((name, args))
            responses = {
                "get_current_identity": {"identity": self.identity},
                "get_workspace_info": {"workspace": {"workspace_id": WORKSPACE},
                                       "installed_by": {"workspace_membership_id": self.installer}},
                "share_agent_resources": {"disabled_tool_ids": [], "tools": []},
                "send_message": {"message_id": "posted-1"},
            }
            # Only the registered Ando tool names are accepted. An invented alias
            # must fail the actual transport, not be taught to the mock.
            if name not in responses:
                result = {"isError": True, "content": [{"type": "text", "text": "Unknown tool"}]}
            else:
                result = {"content": [{"type": "text", "text": json.dumps(responses[name])}]}
        return self.httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    async def test_registered_sender_posts_without_gateway_and_preserves_thread(self):
        from tools.send_message_targets import resolve_send_target

        # CLI and cron use the same resolver, with different unresolved-target
        # policies. Neither should need an earlier incoming chat to populate the directory.
        namespaced = f"{WORKSPACE}/{VALUE['agent_membership_id']}/{CHAT}"
        for chat in (CHAT, namespaced):
            for thread_id in (None, THREAD):
                for cron in (False, True):
                    with self.subTest(chat=chat, thread_id=thread_id, cron=cron):
                        target = chat + (f":{thread_id}" if thread_id else "")
                        with patch("gateway.channel_directory.resolve_channel_name", return_value=None):
                            parsed_chat, parsed_thread, error = resolve_send_target(
                                "ando", target, pass_unresolved_references=cron
                            )
                        self.assertIsNone(error)
                        self.assertEqual((parsed_chat, parsed_thread), (chat, thread_id))
                        await self.assert_send(parsed_chat, parsed_thread)

    async def assert_send(self, chat, thread_id):
        self.calls.clear()
        result = await self.send("ando", self.config, chat, "Daily report", thread_id=thread_id)
        self.assertEqual(result, {"success": True, "message_id": "posted-1"})
        args = {"conversation_id": CHAT, "markdown_content": "Daily report"}
        if thread_id:
            args["thread_root_message_id"] = thread_id
        self.assertEqual([name for name, _ in self.calls], [
            "get_current_identity", "get_workspace_info", "share_agent_resources", "send_message",
        ])
        self.assertEqual(self.calls[-1], ("send_message", args))

    def test_malformed_native_targets_do_not_become_top_level_cron_destinations(self):
        from tools.send_message_targets import resolve_send_target

        for target in (f"{CHAT}:", f"{CHAT}:bad-thread", f"{CHAT}:{THREAD}:extra",
                       f"{WORKSPACE}/{CHAT}", f"{CHAT}/{CHAT}/{CHAT}/{CHAT}"):
            with self.subTest(target=target), patch("gateway.channel_directory.resolve_channel_name", return_value=None):
                chat, thread, error = resolve_send_target("ando", target, pass_unresolved_references=True)
                self.assertIsNone(chat)
                self.assertIsNone(thread)
                self.assertIsNotNone(error)

    async def test_identity_or_installer_mismatch_posts_nothing(self):
        for field, value in (("workspace_id", "other"), ("workspace_membership_id", "other"),
                             ("identity_type", "user"), ("installer", "other")):
            with self.subTest(field=field):
                before = dict(self.identity)
                self.calls.clear()
                if field == "installer":
                    self.installer = value
                else:
                    self.identity[field] = value
                result = await self.send("ando", self.config, CHAT, "Private report")
                self.assertIn("error", result)
                self.assertFalse(any(name == "send_message" for name, _ in self.calls))
                self.identity = before
                self.installer = VALUE["connected_by_membership_id"]

    async def test_cli_reports_partial_delivery_when_host_drops_a_missing_file(self):
        from gateway.config import GatewayConfig, Platform
        from tools.send_message_tool import send_message_tool

        config = GatewayConfig(platforms={Platform("ando"): self.config})
        with (
            patch("gateway.config.load_gateway_config", return_value=config),
            patch("tools.send_message_tool.prepare_send_message_platforms"),
        ):
            result = json.loads(await asyncio.to_thread(send_message_tool, {
                "target": f"ando:{CHAT}",
                "message": f"Daily report\nMEDIA:{self.tmp.name}/missing.csv",
            }))
        # Hermes drops missing paths before calling any platform sender. Its
        # error must not be documented as proof that the text was never sent.
        self.assertFalse(result["success"])
        self.assertTrue(result["partial_success"])
        self.assertTrue(result["media_dropped"])
        self.assertEqual(self.calls[-1], ("send_message", {
            "conversation_id": CHAT, "markdown_content": "Daily report",
        }))

    async def test_cron_reports_partial_delivery_when_host_drops_a_missing_file(self):
        from cron.scheduler_delivery import _deliver_result
        from gateway.config import GatewayConfig, Platform

        config = GatewayConfig(platforms={Platform("ando"): self.config})
        with (
            patch("gateway.config.load_gateway_config", return_value=config),
            patch("cron.scheduler.load_config", return_value={"cron": {"wrap_response": False}}),
        ):
            error = await asyncio.to_thread(_deliver_result,
                {"id": "daily-report", "deliver": f"ando:{CHAT}"},
                f"Daily report\nMEDIA:{self.tmp.name}/missing.csv")
        self.assertIn("media attachment(s) dropped", error)
        self.assertEqual(self.calls[-1], ("send_message", {
            "conversation_id": CHAT, "markdown_content": "Daily report",
        }))
