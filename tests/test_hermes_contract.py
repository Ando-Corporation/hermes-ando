"""Run against an explicit upstream Hermes checkout, never a fake BasePlatformAdapter.

HERMES_SOURCE=/path/to/verified/hermes python -m unittest discover ...
Without that checkout these provider compatibility tests are reported skipped.
"""

import asyncio
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from hermes_test_support import load_hermes_source

from test_delivery import CHANNEL_ONE, CHANNEL_TWO, FakeTransport, event


def hermes_has_display_tiers():
    import inspect
    from gateway.platform_registry import PlatformEntry

    return "display_tier" in inspect.signature(PlatformEntry).parameters


@unittest.skipUnless(
    os.environ.get("HERMES_SOURCE"),
    "Set HERMES_SOURCE to run real Hermes lifecycle compatibility tests",
)
class HermesContractTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.env = patch.dict(os.environ, {"HERMES_HOME": self.tmp.name})
        self.env.start()
        load_hermes_source()
        from gateway.platform_registry import PlatformEntry, platform_registry
        from gateway.config import PlatformConfig
        from plugin.adapter import AndoAdapter, register
        from plugin.delivery import MessageDelivery
        from plugin.state import DeliveryState

        register(
            SimpleNamespace(
                register_platform=lambda **kw: platform_registry.register(
                    PlatformEntry(**kw)
                )
            )
        )
        self.adapter = AndoAdapter(
            PlatformConfig(
                enabled=True,
                typing_indicator=False,
                gateway_restart_notification=False,
                extra={
                    "workspace_id": "workspace",
                    "membership_id": "agent",
                    "mcp_server": "ando",
                    "allowed_users": ["human"],
                    "group_sessions_per_user": False,
                },
            )
        )
        self.state = DeliveryState(
            Path(self.tmp.name) / "delivery.sqlite3", "workspace", "agent"
        )
        self.transport = FakeTransport()
        self.adapter._delivery = MessageDelivery(
            self.transport,
            self.state,
            "workspace",
            "agent",
            ["human"],
            self.adapter._dispatch,
        )

    async def asyncTearDown(self):
        await self.adapter.disconnect()
        self.state.close()
        from gateway.status import flush_runtime_status_async

        self.assertTrue(await flush_runtime_status_async())
        self.env.stop()
        # Current Hermes persists turn markers through asyncio.to_thread.
        # Drain the isolated loop's executor before removing its profile home.
        await asyncio.get_running_loop().shutdown_default_executor()
        self.tmp.cleanup()

    def test_manifest_accepts_verified_hosts_and_gates_the_next_major(self):
        from hermes_cli.plugins_manifest import parse_manifest_file, requires_hermes_error

        plugin_dir = Path(__file__).resolve().parents[1] / "plugin"
        manifest = parse_manifest_file(
            plugin_dir / "plugin.yaml", plugin_dir, "fixture", "fixture"
        )
        self.assertIsNotNone(manifest)
        for version, allowed in [("0.23.6", True), ("1.0.0", True),
                                 ("1.1.1", True), ("1.99.0", True), ("2.0.0", False)]:
            with self.subTest(version=version), patch(
                "hermes_cli.plugins_manifest.running_hermes_version", return_value=version
            ):
                self.assertEqual(requires_hermes_error(manifest) is None, allowed)

    async def test_second_receiver_for_the_same_agent_is_refused(self):
        self.adapter.config.extra.update(
            credential_mode="invitation", installer_id="human"
        )
        with (
            patch("hermes_cli.config.load_config", return_value={"display": {
                "platforms": {"ando": {
                    "tool_progress": "off", "interim_assistant_messages": False,
                }},
            }}),
            patch("gateway.status.acquire_scoped_lock", return_value=(False, {"pid": 1})),
        ):
            self.assertFalse(await self.adapter.connect())
        self.assertEqual(self.adapter.fatal_error_code, "lock_conflict")

    async def test_live_cron_send_preserves_the_thread_metadata(self):
        from tools import send_message_tool

        with patch.object(send_message_tool, "_live_adapter", return_value=(None, self.adapter)):
            result = await send_message_tool._send_via_adapter(
                "ando", self.adapter.config, CHANNEL_TWO, "Scheduled report", thread_id="root-1"
            )
        self.assertTrue(result["success"])
        self.assertEqual(self.transport.calls[-1], (
            "send_message", {"conversation_id": CHANNEL_TWO, "markdown_content": "Scheduled report",
                             "thread_root_message_id": "root-1"},
        ))

    async def test_live_cron_posts_elsewhere_or_reports_busy_without_waiting_for_the_turn(self):
        from cron.scheduler_delivery import _deliver_result
        from gateway.config import GatewayConfig, HomeChannel, Platform

        cases = [("origin", CHANNEL_ONE, destination, thread) for destination, thread in (
            (CHANNEL_ONE, None), (CHANNEL_ONE, "active-thread"),
            (CHANNEL_TWO, None), (CHANNEL_TWO, "scheduled-thread"),
        )]
        # Home targets bypass Hermes's explicit-target parser. They must reach
        # the same UUID destination checks, including in fallback delivery.
        cases += [("ando", CHANNEL_ONE, destination, "active-thread") for destination in (
            "#reports", "reports", CHANNEL_ONE.upper(), CHANNEL_TWO.upper(),
        )]
        # Ando can store case variants as distinct chats. Match the exact
        # incoming ID and preserve outbound spelling, rather than folding case.
        cases.append(("ando", CHANNEL_ONE.upper(), CHANNEL_ONE.upper(), "active-thread"))
        for deliver, incoming_chat, destination, thread in cases:
            with self.subTest(deliver=deliver, incoming_chat=incoming_chat, destination=destination, thread=thread):
                self.transport.conversation_id = incoming_chat
                started, finish = asyncio.Event(), asyncio.Event()

                async def handler(incoming):
                    started.set()
                    await finish.wait()
                    return "Answer to the human"

                self.adapter.set_message_handler(handler)
                event_id = f"event-{deliver}-{incoming_chat}-{destination}-{thread}"
                turn = asyncio.create_task(self.adapter._delivery.handle(
                    event(event_id, f"message-{thread}", "active-thread", conversation_id=incoming_chat)
                ))
                await asyncio.wait_for(started.wait(), 5)
                active = self.adapter._delivery.active
                chat = f"workspace/agent/{destination}"
                self.adapter.config.home_channel = HomeChannel(
                    platform=Platform("ando"), chat_id=destination, name="Reports", thread_id=thread,
                )
                job = {"id": "daily-report", "deliver": deliver, "origin": {
                    "platform": "ando", "chat_id": chat, "thread_id": thread,
                }}
                config = GatewayConfig(platforms={Platform("ando"): self.adapter.config})
                loop = asyncio.get_running_loop()
                runner = SimpleNamespace(adapters={Platform("ando"): self.adapter}, _gateway_loop=loop)
                first_call = len(self.transport.calls)
                try:
                    with (
                        patch("gateway.config.load_gateway_config", return_value=config),
                        patch("cron.scheduler.load_config", return_value={"cron": {"wrap_response": False}}),
                        patch("gateway.run._gateway_runner_ref", return_value=runner),
                        # Exercise Hermes's real timeout/fallback behavior without
                        # waiting a minute. The incoming turn stays blocked throughout.
                        patch("cron.scheduler_delivery._LIVE_SEND_CONFIRM_TIMEOUT_SECS", 0.1),
                    ):
                        error = await asyncio.wait_for(asyncio.to_thread(
                            _deliver_result, job, "Scheduled report",
                            {Platform("ando"): self.adapter}, loop,
                        ), 5)
                    self.assertFalse(turn.done())
                    self.assertIs(self.adapter._delivery.active, active)
                    self.assertEqual(self.state.replies(event_id), [])
                    posts = [args for name, args in self.transport.calls[first_call:] if name == "send_message"]
                    if destination in ("#reports", "reports"):
                        self.assertIsNotNone(error)
                        self.assertEqual(posts, [])
                    elif destination == incoming_chat:
                        self.assertIsNotNone(error)
                        self.assertIn("busy", error)
                        self.assertEqual(posts, [])
                    else:
                        self.assertIsNone(error)
                        args = {"conversation_id": destination, "markdown_content": "Scheduled report"}
                        if thread is not None:
                            args["thread_root_message_id"] = thread
                        self.assertEqual(posts, [args])
                finally:
                    finish.set()
                    await asyncio.wait_for(turn, 5)
                replies = self.state.replies(event_id)
                self.assertEqual(len(replies), 1)
                self.assertEqual(replies[0][2]["markdown_content"], "Answer to the human")

    def test_registration_without_display_tiers_still_loads(self):
        # Hermes before v0.21.6 rejects display_tier; the plugin must still
        # register there (noisier) instead of failing to load.
        import dataclasses
        from gateway import platform_registry
        from plugin.adapter import register

        older = dataclasses.make_dataclass(
            "PlatformEntry",
            [
                (f.name, f.type, f)
                for f in dataclasses.fields(platform_registry.PlatformEntry)
                if f.name != "display_tier"
            ],
        )
        registered = []
        with (
            patch.object(platform_registry, "PlatformEntry", older),
            self.assertLogs("plugin.adapter", "WARNING") as logs,
        ):
            register(SimpleNamespace(register_platform=lambda **kw: registered.append(older(**kw))))
        self.assertEqual(registered[0].name, "ando")
        self.assertIn("update Hermes", logs.output[0])
        if hermes_has_display_tiers():
            register(SimpleNamespace(register_platform=lambda **kw: registered.append(kw)))
            self.assertEqual(registered[1]["display_tier"], "low")

    async def test_disconnect_releases_the_receiver_lock(self):
        # Hermes moved release_scoped_lock out of gateway.status; a failed
        # import here left the gateway unable to finish disconnecting.
        from gateway.status import acquire_scoped_lock
        from plugin.protocol import lock_acquired

        locks = Path(self.tmp.name) / "locks"
        with patch.dict(os.environ, {"HERMES_GATEWAY_LOCK_DIR": str(locks)}):
            self.adapter._lock_key = "workspace:agent"
            self.assertTrue(lock_acquired(acquire_scoped_lock("ando", "workspace:agent")))
            self.assertEqual(len(list(locks.glob("*.lock"))), 1)
            await self.adapter.disconnect()
            self.assertEqual(list(locks.glob("*.lock")), [])
        self.assertIsNone(self.adapter._lock_key)

    async def test_idle_delivery_starts_real_background_turn_and_waits_for_confirmed_reply(
        self,
    ):
        started = asyncio.Event()
        finish = asyncio.Event()

        async def handler(incoming):
            self.assertFalse(incoming.allow_gateway_control)
            self.assertTrue(incoming.source.role_authorized)
            started.set()
            await finish.wait()
            return "A real Hermes lifecycle reply"

        self.adapter.set_message_handler(handler)
        delivery = asyncio.create_task(self.adapter._delivery.handle(event()))
        await asyncio.wait_for(started.wait(), 5)
        self.assertFalse(delivery.done())
        self.assertFalse(self.state.completed("event-1"))
        finish.set()
        await asyncio.wait_for(delivery, 5)
        self.assertTrue(self.state.completed("event-1"))
        self.assertTrue(any(name == "reply_to_message" for name, _ in self.transport.calls))

    async def test_silent_no_reply_completes_through_real_hermes_lifecycle(self):
        from gateway.config import GatewayConfig
        from gateway.response_filters import is_intentional_silence_agent_result, silence_allowed
        from gateway.session import AsyncSessionStore, SessionStore
        from plugin.protocol import SILENT_REPLY_TOKEN

        config = GatewayConfig(platforms={self.adapter.platform: self.adapter.config})
        store = AsyncSessionStore(SessionStore(Path(self.tmp.name) / "sessions", config))
        self.adapter.gateway_runner = SimpleNamespace(async_session_store=store)

        async def handler(incoming):
            self.assertIn(f"exactly {SILENT_REPLY_TOKEN} ", incoming.channel_prompt)
            # The real gateway saves the marker but suppresses it before
            # voice synthesis and sends the adapter an empty response.
            self.assertTrue(is_intentional_silence_agent_result({}, SILENT_REPLY_TOKEN))
            self.assertTrue(silence_allowed(None, incoming.reply_expected))
            session = await store.get_or_create_session(incoming.source)
            await store.append_to_transcript(session.session_id, {
                "role": "user", "message_id": incoming.message_id, "content": incoming.text,
            })
            await store.append_to_transcript(session.session_id, {
                "role": "assistant", "content": SILENT_REPLY_TOKEN,
            })
            return ""

        self.adapter.set_message_handler(handler)
        await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
        self.assertTrue(self.state.completed("event-1"))
        self.assertEqual(self.state.replies("event-1"), [])
        self.assertFalse(
            any(
                name in {"send_message", "reply_to_message", "report_problem"}
                for name, _ in self.transport.calls
            )
        )
        # Re-delivering after silent completion neither regenerates nor reports an interruption.
        await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
        self.assertFalse(
            any(
                name in {"send_message", "reply_to_message", "report_problem"}
                for name, _ in self.transport.calls
            )
        )

    async def test_original_silence_cannot_confirm_an_empty_summary_followup(self):
        from gateway.platforms.base import _reply_anchor_for_event

        rows = []
        store = SimpleNamespace(
            lookup_by_session_key=AsyncMock(return_value=SimpleNamespace(session_id="session")),
            load_transcript=AsyncMock(return_value=rows),
        )
        self.adapter.gateway_runner = SimpleNamespace(async_session_store=store)

        async def handler(incoming):
            self.assertEqual(_reply_anchor_for_event(incoming), "message-1")
            if not rows:
                rows.extend([
                    {"role": "user", "message_id": incoming.message_id},
                    {"role": "assistant", "content": "NO_REPLY"},
                ])
            return ""

        self.adapter.set_message_handler(handler)
        delivery = self.adapter._delivery
        await asyncio.wait_for(delivery.handle(event()), 5)
        self.assertTrue(self.state.completed("event-1"))
        with self.assertRaisesRegex(RuntimeError, "without a confirmed"):
            await asyncio.wait_for(delivery.handle(
                event(), event_key="call-summary:ready", preface="The summary is ready."
            ), 5)
        self.assertFalse(self.state.completed("call-summary:ready"))

    async def test_voice_input_never_speaks_a_silent_reply(self):
        from plugin.protocol import SILENT_REPLY_TOKEN

        self.adapter.set_message_handler(AsyncMock(side_effect=[SILENT_REPLY_TOKEN, "Real answer"]))
        with (
            patch.object(self.adapter, "_cache_attachments", return_value=(["note.wav"], ["audio/wav"], [])),
            patch.object(self.adapter, "_should_auto_tts_for_chat", return_value=True),
            patch.object(self.adapter, "_synthesize_auto_tts", return_value=([], None)) as speak,
        ):
            await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
            speak.assert_not_awaited()
            self.assertTrue(self.state.completed("event-1"))
            self.assertEqual(self.state.replies("event-1"), [])
            await asyncio.wait_for(self.adapter._delivery.handle(event("e2", "m2")), 5)
            speak.assert_awaited_once()
            self.assertEqual(speak.await_args.args[0], "Real answer")

    async def test_only_ando_retries_a_failed_reply(self):
        from gateway import delivery_ledger

        async def handler(incoming):
            return "An **answer**"

        self.adapter.set_message_handler(handler)
        self.transport.fail_send = True
        with (
            patch.object(delivery_ledger, "ledger_enabled", return_value=True),
            patch.object(delivery_ledger, "record_obligation") as record,
            patch.object(self.adapter, "_send_plain_fallback", wraps=self.adapter._send_plain_fallback) as fallback,
            self.assertRaisesRegex(RuntimeError, "did not complete"),
        ):
            await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
        record.assert_not_called()
        fallback.assert_not_called()
        self.assertFalse(self.state.completed("event-1"))
        self.transport.fail_send = False
        await self.adapter._delivery.handle(event())
        writes = [(name, args) for name, args in self.transport.calls
                  if name in {"reply_to_message", "send_message"}]
        self.assertEqual(len(writes), 2)
        self.assertEqual(writes[0], writes[1])
        self.assertEqual(writes[0][0], "reply_to_message")
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_held_reply_gets_a_second_hermes_turn_in_the_same_session(self):
        from plugin.transport import ToolError

        original = self.transport.call
        incoming_events = []

        async def another_agent_answered_first(name, args):
            if name == "get_thread_replies":
                return {"items": [{"id": "newer-1", "content": "Their status"}]}
            if (
                name == "reply_to_message"
                and args.get("seen_through_message_id") != "newer-1"
            ):
                self.transport.calls.append((name, args))
                raise ToolError("Held", "conflict", "newer_thread_messages")
            return await original(name, args)

        async def handler(incoming):
            incoming_events.append(incoming)
            return f"Answer {len(incoming_events)}"

        self.transport.call = another_agent_answered_first
        self.adapter.set_message_handler(handler)
        await asyncio.wait_for(self.adapter._delivery.handle(event(thread="root")), 5)
        first, second = incoming_events
        self.assertEqual(
            self.adapter._event_session_key(first), self.adapter._event_session_key(second)
        )
        self.assertNotEqual(first.message_id, second.message_id)
        self.assertIn("Their status", second.text)
        self.assertIn("Answer 1", second.text)
        self.assertEqual(
            [args["markdown_content"] for name, args in self.transport.calls
             if name in {"reply_to_message", "send_message"}],
            ["Answer 1", "Answer 2"],
        )
        self.assertTrue(self.state.completed("event-1"))

    async def test_followups_share_session_and_other_threads_stay_isolated(self):
        keys = []

        async def handler(incoming):
            keys.append(self.adapter._event_session_key(incoming))
            return "reply"

        self.adapter.set_message_handler(handler)
        frames = [
            event(),
            # A follow-up in the thread the first reply started.
            event("e2", "m2", "message-1"),
            # A new top-level message starts its own thread and session.
            event("e3", "m3"),
            event("e4", "m4", "root"),
        ]
        for frame in frames:
            await asyncio.wait_for(self.adapter._delivery.handle(frame), 5)
            # Let the real base-class task release its guard after the lifecycle hook.
            await asyncio.sleep(0)
        self.assertEqual(keys[0], keys[1])
        self.assertEqual(len({keys[0], keys[2], keys[3]}), 3)

    async def test_registered_tier_keeps_ando_quiet_unless_the_operator_opts_in(self):
        if not hermes_has_display_tiers():
            self.skipTest("This Hermes predates display tiers (v0.21.6)")
        from gateway.display_config import resolve_display_setting

        quiet = {
            "tool_progress": "off",
            "interim_assistant_messages": False,
            "long_running_notifications": False,
            "busy_ack_detail": False,
            "streaming": False,
        }
        for setting, value in quiet.items():
            self.assertEqual(resolve_display_setting({}, "ando", setting), value)
        opted_in = {"display": {"platforms": {"ando": {"long_running_notifications": True}}}}
        self.assertTrue(
            resolve_display_setting(opted_in, "ando", "long_running_notifications")
        )

    async def test_setup_wins_over_global_and_legacy_progress_overrides(self):
        from gateway.display_config import resolve_display_setting
        from plugin.display import configure_reply_only, check_reply_only
        from plugin.protocol import SetupRequired

        config = {"display": {
            "tool_progress": "all", "interim_assistant_messages": True,
            "tool_progress_overrides": {"ando": "all"},
        }}
        with self.assertRaises(SetupRequired):
            check_reply_only(config)
        configure_reply_only(config)
        check_reply_only(config)
        self.assertEqual(resolve_display_setting(config, "ando", "tool_progress"), "off")
        self.assertFalse(resolve_display_setting(config, "ando", "interim_assistant_messages"))
        config["display"]["platforms"]["ando"]["tool_progress"] = "all"
        with self.assertRaises(SetupRequired):
            check_reply_only(config)

    async def test_unsafe_profile_cannot_start_receiving(self):
        self.adapter.config.extra["installer_id"] = "human"
        with patch("hermes_cli.config.load_config", return_value={
            "display": {"tool_progress": "all"}
        }):
            self.assertFalse(await self.adapter.connect())
        self.assertIsNone(self.adapter._receiver)
        self.assertIsNone(self.adapter._lock_key)

    async def test_interim_sends_and_statuses_never_become_the_reply(self):
        from gateway.run import _interim_metadata

        edits = {}

        async def handler(incoming):
            chat = incoming.source.chat_id
            beat = await self.adapter.send(
                chat, "⏳ Working — 3 min", metadata=_interim_metadata()
            )
            edited = await self.adapter.edit_message(chat, beat.message_id, "⏳ Working — 6 min")
            edits["heartbeat"] = edited.success
            first = await self.adapter.send_or_update_status(chat, "context", "Compressing")
            again = await self.adapter.send_or_update_status(chat, "context", "Compressed")
            edits["status"] = again.message_id == first.message_id
            edits["foreign"] = (
                await self.adapter.edit_message(chat, "someone-else", "x")
            ).success
            return "A real Hermes lifecycle reply"

        self.adapter.set_message_handler(handler)
        await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
        self.assertEqual(edits, {"heartbeat": True, "status": True, "foreign": False})
        self.assertEqual(
            [(tool, args["markdown_content"]) for _, tool, args, _ in self.state.replies("event-1")],
            [("reply_to_message", "A real Hermes lifecycle reply")],
        )
        self.assertEqual(self.transport.posted, 2)
        self.assertTrue(self.state.completed("event-1"))
        # Statuses are not editable after their turn.
        late = await self.adapter.edit_message(
            "workspace/agent/conversation", "status-1", "late"
        )
        self.assertFalse(late.success)

    async def test_gateway_setup_notices_stay_out_of_ando_and_the_reply(self):
        from gateway.run_notifications import GatewayNotificationsMixin

        runner = SimpleNamespace(
            config=None,
            _delivery_adapter_for=lambda source: self.adapter,
            _thread_metadata_for_source=lambda source: None,
        )

        async def handler(incoming):
            # The one-time "No home channel is set... type /sethome" prompt.
            await GatewayNotificationsMixin._deliver_platform_notice(
                runner, incoming.source, "📬 No home channel is set for Ando."
            )
            return "A real Hermes lifecycle reply"

        self.adapter.set_message_handler(handler)
        with self.assertLogs("plugin.adapter", "WARNING"):
            await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
        self.assertEqual(
            [args["markdown_content"] for _, _, args, _ in self.state.replies("event-1")],
            ["A real Hermes lifecycle reply"],
        )
        self.assertEqual(self.transport.posted, 0)

    async def test_gateway_failure_does_not_complete_delivery(self):
        async def handler(_):
            raise RuntimeError("simulated provider failure")

        self.adapter.set_message_handler(handler)
        with self.assertRaisesRegex(RuntimeError, "did not complete"):
            await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)
        self.assertFalse(self.state.completed("event-1"))
        self.assertEqual(self.state.replies("event-1"), [])

    async def test_no_handler_fails_instead_of_silently_acknowledging(self):
        with self.assertRaisesRegex(RuntimeError, "message handler"):
            await asyncio.wait_for(self.adapter._delivery.handle(event()), 5)

    async def test_invitation_defaults_to_ando_delivery_and_explicit_narrowing(self):
        from plugin.adapter import local_allowed_users
        with patch.dict(os.environ, {}, clear=True):
            extra = {"installer_id": "human", "credential_mode": "invitation"}
            # Existing profiles with allowed_users omitted stay installer-only.
            self.assertEqual(local_allowed_users(extra), ["human"])
            # New profiles save ["*"] explicitly; explicit lists are honored.
            self.assertEqual(local_allowed_users({**extra, "allowed_users": ["*"]}), ["*"])
            self.assertEqual(
                local_allowed_users({**extra, "allowed_users": ["human"]}),
                ["human"],
            )
            self.assertEqual(local_allowed_users({**extra, "allowed_users": []}), [])
            self.assertEqual(
                local_allowed_users({**extra, "allowed_users": ["human", "agent-2"]}),
                ["human", "agent-2"],
            )
            with patch.dict(os.environ, {"ANDO_ALLOWED_USERS": "human"}):
                self.assertEqual(local_allowed_users(extra), ["human"])
            with patch.dict(os.environ, {"ANDO_ALLOWED_USERS": "other, agent-2"}):
                self.assertEqual(local_allowed_users(extra), ["other", "agent-2"])
            with patch.dict(os.environ, {"ANDO_ALLOW_ALL_USERS": "true"}):
                self.assertEqual(local_allowed_users(extra), ["*"])
            # Legacy OAuth profiles keep their private default.
            self.assertEqual(local_allowed_users({"installer_id": "human"}), ["human"])

    async def test_sender_outside_explicit_allowed_users_cannot_start_host_turn(self):
        calls = []
        async def handler(incoming):
            calls.append(incoming)
            return "reply"
        self.adapter.set_message_handler(handler)
        frame = event()
        frame["payload"]["data"]["object"]["authorWorkspaceMembershipId"] = "other-agent"
        await self.adapter._delivery.handle(frame)
        self.assertEqual(calls, [])
        self.assertFalse(any(name in {"send_message", "reply_to_message"}
                             for name, _ in self.transport.calls))

    async def test_default_invitation_profile_answers_another_agent(self):
        from plugin.adapter import local_allowed_users
        seen = []
        async def handler(incoming):
            seen.append(incoming.source.role_authorized)
            return "reply"
        self.adapter.set_message_handler(handler)
        with patch.dict(os.environ, {}, clear=True):
            self.adapter.extra = {
                **self.adapter.extra,
                "credential_mode": "invitation",
                "installer_id": "human",
                "allowed_users": ["*"],
            }
            self.adapter._delivery.allowed_users = set(local_allowed_users(self.adapter.extra))
            original = self.transport.call
            async def other_source(name, args):
                result = await original(name, args)
                if name == "get_message":
                    result["data"]["authorWorkspaceMembershipId"] = "other-agent"
                return result
            self.transport.call = other_source
            frame = event()
            frame["payload"]["data"]["object"]["authorWorkspaceMembershipId"] = "other-agent"
            await asyncio.wait_for(self.adapter._delivery.handle(frame), 5)
        self.assertEqual(seen, [True])

    async def test_unchecked_source_does_not_delegate_authorization(self):
        seen = []
        async def handler(incoming):
            seen.append(incoming.source.role_authorized)
            return "reply"
        self.adapter.set_message_handler(handler)
        # Defense in depth: even if intake is accidentally wider, the source
        # must not assert a local grant for an author absent from config.
        self.adapter._delivery.allowed_users = None
        original = self.transport.call
        async def other_source(name, args):
            result = await original(name, args)
            if name == "get_message":
                result["data"]["authorWorkspaceMembershipId"] = "other-agent"
            return result
        self.transport.call = other_source
        frame = event()
        frame["payload"]["data"]["object"]["authorWorkspaceMembershipId"] = "other-agent"
        await self.adapter._delivery.handle(frame)
        self.assertEqual(seen, [False])

    async def test_approval_reply_resolves_the_blocked_turn_in_its_session(self):
        from tools.approval import _gateway_queues, _lock, resolve_gateway_approval
        # This fixture creates Hermes's own pending approval, not a plugin API.
        try:
            from approval.gateway_wait import _ApprovalEntry
        except ModuleNotFoundError as exc:
            if exc.name not in {"approval", "approval.gateway_wait"}:
                raise
            from tools.approval_gateway_wait import _ApprovalEntry

        self.adapter.config.extra["installer_id"] = "human"
        waiting = asyncio.Event()
        entry = _ApprovalEntry({"command": "send email"})
        commands = []

        async def handler(incoming):
            key = self.adapter._event_session_key(incoming)
            if incoming.text.startswith("/approve"):
                # Hermes's own /approve, reached past the busy session.
                self.assertTrue(incoming.allow_gateway_control)
                commands.append(incoming.text)
                resolve_gateway_approval(key, "once")
                return "Approved"
            self.assertFalse(incoming.allow_gateway_control)
            with _lock:
                _gateway_queues.setdefault(key, []).append(entry)
            # Hermes's text prompt, marked as one, is not the turn's reply.
            await self.adapter.send(
                self.adapter._delivery.chat_id(self.adapter._delivery.active),
                "Reply /approve to run it once",
                metadata={"is_approval_prompt": True},
            )
            waiting.set()
            await asyncio.to_thread(entry.event.wait, 5)
            return "Sent" if entry.result == "once" else "Timed out"

        self.adapter.set_message_handler(handler)
        turn = asyncio.create_task(self.adapter._delivery.handle(event()))
        await asyncio.wait_for(waiting.wait(), 5)
        reply = {"id": "m2", "conversation_id": "conversation", "content": "approve"}
        ref = {"message_id": "m2", "conversation_id": "conversation", "author_id": "human"}
        self.assertIsNone(await self.adapter._approval({**ref, "author_id": "other"}, reply))
        answer = await self.adapter._approval(ref, reply)
        self.assertIsNotNone(answer)
        await asyncio.wait_for(answer(), 5)
        await asyncio.wait_for(turn, 5)
        self.assertEqual(commands, ["/approve"])
        replies = [args for _, _, args, _ in self.state.replies("event-1")]
        # The prompt and confirmation are status lines; only the answer is the reply.
        self.assertEqual([r["markdown_content"] for r in replies], ["Sent"])
        self.assertIsNone(await self.adapter._approval(ref, reply))


if __name__ == "__main__":
    unittest.main()
