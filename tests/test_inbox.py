import asyncio
import contextlib
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugin.inbox import InboxRecovery
from plugin.transport import ToolError
from plugin.delivery import MessageDelivery
from plugin.protocol import SetupRequired
from plugin.state import DeliveryState
from test_delivery import FakeTransport, event

OWNER = "11111111-1111-4111-8111-111111111111"
ITEM = {
    "event_id": "inbox-1",
    "revision": "r1",
    "type": "direct_message",
    "conversation_id": "conversation",
    "message_id": "message-2",
    "thread_root_message_id": None,
    "recovery": {
        "tool": "get_messages_by_time_range",
        "arguments": {"conversation_id": "conversation", "start_at": 1, "end_at": 5},
    },
}


class Transport(FakeTransport):
    def __init__(self):
        super().__init__()
        self.connection = {"receiver_id": OWNER}
        self.archived = False
        self.conflict = False
        self.stale = False
        self.sweeps = []

    async def call(self, name, args):
        if name == "get_agent_inbox":
            self.sweeps.append(copy.deepcopy(args))
            # Empty first page must still be followed.
            if "cursor" not in args:
                return {"items": [], "page": {"has_more": True, "next_cursor": "next"}}
            return {
                "items": []
                if self.archived
                else [copy.deepcopy(ITEM)],
                "page": {"has_more": False},
            }
        if name == "acknowledge_agent_inbox_item":
            self.calls.append((name, copy.deepcopy(args)))
            if self.conflict:
                return {"status": "execution_conflict"}
            if self.stale:
                return {"status": "stale_revision"}
            if args["state"] == "handled":
                self.archived = True
            return {
                "status": "acknowledged",
                "execution_id": OWNER,
                "current_revision": "r2",
            }
        if name == "get_messages_by_time_range":
            number = "1" if "cursor" not in args else "2"
            return {
                "items": [
                    {
                        "id": "message-" + number,
                        "conversation_id": "conversation",
                        "authorWorkspaceMembershipId": "human",
                        "thread_root_message_id": None,
                        "content": "request " + number,
                    }
                ],
                "coverage": {"omitted_count": 0, "content_truncated": False},
                "page": {
                    "has_more": number == "1",
                    "next_cursor": "history-next" if number == "1" else None,
                },
            }
        return await super().call(name, args)


class InboxTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = DeliveryState(
            Path(self.tmp.name) / "state.sqlite3", "workspace", "agent"
        )
        self.transport = Transport()
        self.turns = []

        async def dispatch(ref, message, disabled):
            self.turns.append(message)
            await self.delivery.send(self.delivery.chat_id(ref), "Done")

        self.delivery = MessageDelivery(
            self.transport, self.state, "workspace", "agent", ["human"], dispatch,
            credential_mode="invitation"
        )
        self.inbox = InboxRecovery(self.transport, self.delivery)

    def tearDown(self):
        self.state.close()
        self.tmp.cleanup()

    async def test_recovery_follows_all_pages_and_live_overlap_never_regenerates(self):
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertIn("request 1", self.turns[0]["content"])
        self.assertIn("request 2", self.turns[0]["content"])
        self.assertTrue(self.state.completed("message:message-1"))
        self.assertTrue(self.state.completed("message:message-2"))
        await self.inbox.on_event(event(message_id="message-1"))
        # A live event only wakes the worker; its sweep never regenerates.
        self.assertTrue(self.inbox.wanted.is_set())
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.sweeps[1]["cursor"], "next")
        # One default-scope stream: an empty inbox costs one call, not one per scope.
        self.assertNotIn("scope", self.transport.sweeps[0])
        self.assertTrue(self.transport.archived)

    async def test_notice_with_message_starts_one_turn_and_can_end_silently(self):
        item = {**self.message_item(), "type": "notice"}
        original = self.transport.call

        async def notice_inbox(name, args):
            if name == "get_agent_inbox":
                return {"items": [item], "page": {"has_more": False}}
            return await original(name, args)

        async def silent(ref, message, disabled):
            self.turns.append(message)
            await self.delivery.send(self.delivery.chat_id(ref), "NO_REPLY")

        self.transport.call = notice_inbox
        self.delivery.dispatch = silent
        await self.inbox.sweep()
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertTrue(self.state.completed("message:message-2"))
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")
        self.assertFalse(any(
            name in {"send_message", "reply_to_message", "report_problem"}
            for name, _ in self.transport.calls
        ))

    async def test_notice_without_message_does_not_start_or_claim_a_turn(self):
        async def notice_inbox(name, args):
            self.assertEqual(name, "get_agent_inbox")
            return {"items": [{"type": "notice"}], "page": {"has_more": False}}

        self.transport.call = notice_inbox
        await self.inbox.sweep()
        self.assertEqual(self.turns, [])

    async def test_read_items_are_skipped_by_sweep_without_claiming_or_starting_turns(self):
        items = [
            {**self.message_item(), "type": "notice", "handling_state": "read"},
            {**self.message_item(event_id="inbox-unrecoverable", recovery=None), "handling_state": "read"},
            self.summary_item(handling_state="read"),
            self.check_back_item(handling_state="read"),
            self.card_press_item(handling_state="read"),
        ]
        original = self.transport.call

        async def read_inbox(name, args):
            if name == "get_agent_inbox":
                return {"items": [copy.deepcopy(item) for item in items], "page": {"has_more": False}}
            return await original(name, args)

        self.transport.call = read_inbox
        await self.inbox.sweep()
        self.assertEqual(self.turns, [])
        self.assertEqual(self.transport.calls, [])

    async def test_reaction_notice_is_retired_as_read_without_starting_a_turn(self):
        reaction = {
            **self.message_item(
                event_id="inbox_item:agent:reaction:message-2",
                type="notice",
                handling_state="unhandled",
            ),
        }
        original = self.transport.call
        state_on_server = {"handling_state": "unhandled"}

        async def reaction_inbox(name, args):
            if name == "get_agent_inbox":
                return {
                    "items": [{**copy.deepcopy(reaction), "handling_state": state_on_server["handling_state"]}],
                    "page": {"has_more": False},
                }
            if name == "acknowledge_agent_inbox_item" and args["state"] == "read":
                state_on_server["handling_state"] = "read"
            return await original(name, args)

        self.transport.call = reaction_inbox
        await self.inbox.sweep()
        self.assertEqual(self.turns, [])
        self.assertFalse(self.state.completed("message:message-2"))
        self.assertFalse(any(name == "get_message" for name, _ in self.transport.calls))
        acknowledgements = [
            args["state"]
            for name, args in self.transport.calls
            if name == "acknowledge_agent_inbox_item"
        ]
        self.assertEqual(acknowledgements, ["in_progress", "read"])
        # Once retired as read, subsequent sweeps do not touch it again.
        before = len(self.transport.calls)
        await self.inbox.sweep()
        self.assertEqual(len(self.transport.calls), before)

    async def test_competing_receiver_never_generates(self):
        self.transport.conflict = True
        with self.assertRaises(SetupRequired):
            await self.inbox.sweep()
        self.assertEqual(self.turns, [])

    async def test_stale_claim_waits_for_a_fresh_sweep(self):
        self.transport.stale = True
        await self.inbox.sweep()
        self.assertEqual(self.turns, [])

    async def test_uncertain_send_replays_frozen_content_without_new_generation(self):
        self.transport.fail_send = True
        with self.assertRaises(OSError):
            await self.inbox.sweep()
        self.assertFalse(self.transport.archived)
        self.transport.fail_send = False
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertTrue(self.transport.archived)

    async def test_incomplete_history_does_not_generate_or_archive(self):
        original = self.transport.call

        async def incomplete(name, args):
            result = await original(name, args)
            if name == "get_messages_by_time_range":
                result["coverage"]["omitted_count"] = 1
            return result

        self.transport.call = incomplete
        with self.assertRaises(SetupRequired):
            await self.inbox.sweep()
        self.assertEqual(self.turns, [])
        self.assertFalse(self.transport.archived)

    async def test_new_message_does_not_bypass_interrupted_generation(self):
        async def interrupted(*args):
            raise RuntimeError("provider stopped after tool effects")

        self.delivery.dispatch = interrupted
        with self.assertRaises(RuntimeError):
            await self.inbox.handle(copy.deepcopy(ITEM))
        newer = {**ITEM, "message_id": "message-3", "revision": "newer"}
        await self.inbox.handle(newer)
        # The interrupted message gets its one notice, never a second generation;
        # the newer message keeps the claim for its own turn.
        sends = [args for name, args in self.transport.calls if name == "reply_to_message"]
        self.assertEqual(len(sends), 1)
        self.assertIn("Send it again", sends[0]["markdown_content"])
        self.assertTrue(self.state.completed("message:message-2"))
        self.assertFalse(self.transport.archived)
        self.assertFalse(self.state.started("message:message-3"))

    async def test_history_budget_pagination_is_not_missing_content(self):
        original = self.transport.call

        async def truncated_page(name, args):
            result = await original(name, args)
            if name == "get_messages_by_time_range":
                result["coverage"]["content_truncated"] = result["page"]["has_more"]
            return result

        self.transport.call = truncated_page
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertIn("request 2", self.turns[0]["content"])

    async def test_thread_recovery_fetches_original_root_and_replies_in_thread(self):
        item = {**ITEM, "type": "reply", "thread_root_message_id": "root"}
        original = self.transport.call

        async def threaded(name, args):
            result = await original(name, args)
            if name == "get_messages_by_time_range":
                for message in result["items"]:
                    message["thread_root_message_id"] = "root"
            return result

        self.transport.call = threaded
        await self.inbox.handle(item)
        self.assertIn('"id": "root"', self.turns[0]["content"])
        sends = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(sends[0]["message_id"], "message-2")

    async def test_time_range_thread_recovery_seeds_seen_through_from_newest_fetched_reply(
        self,
    ):
        item = {
            **ITEM,
            "type": "reply",
            "message_id": "message-1",
            "thread_root_message_id": "root",
        }
        original = self.transport.call

        async def threaded(name, args):
            if name == "get_message" and args["message_id"] == "message-1":
                return {
                    "data": {
                        "id": "message-1",
                        "conversation_id": "conversation",
                        "authorWorkspaceMembershipId": "human",
                        "thread_root_id": "root",
                        "content": "request 1",
                    }
                }
            result = await original(name, args)
            if name == "get_messages_by_time_range":
                for message in result["items"]:
                    message["thread_root_message_id"] = "root"
            return result

        self.transport.call = threaded
        await self.inbox.handle(item)
        sends = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(sends[0]["message_id"], "message-1")
        self.assertEqual(sends[0]["seen_through_message_id"], "message-2")

    async def test_thread_mention_uses_source_root_when_group_has_no_root(self):
        original = self.transport.call

        async def threaded(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "message-2":
                result["data"]["thread_root_id"] = "root"
            if name == "get_messages_by_time_range":
                for message in result["items"]:
                    if message["id"] == "message-2":
                        message["thread_root_message_id"] = "root"
            return result

        self.transport.call = threaded
        await self.inbox.handle({**ITEM, "type": "mention"})
        self.assertIn('"id": "root"', self.turns[0]["content"])
        self.assertIn("request 2", self.turns[0]["content"])
        self.assertNotIn("request 1", self.turns[0]["content"])
        self.assertFalse(self.state.completed("message:message-1"))
        sends = [(name, args) for name, args in self.transport.calls
                 if name in {"send_message", "reply_to_message"}]
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0][0], "reply_to_message")
        self.assertEqual(sends[0][1]["message_id"], "message-2")

    async def test_unrecoverable_item_is_read_without_fetching_inaccessible_source(self):
        original = self.transport.call

        async def inaccessible(name, args):
            if name == "get_message":
                raise PermissionError("conversation access revoked")
            return await original(name, args)

        self.transport.call = inaccessible
        await self.inbox.handle({**ITEM, "recovery": None})
        self.assertEqual(self.turns, [])
        self.assertEqual(self.state.get("pending:inbox-1"), "")
        acknowledgements = [args["state"] for name, args in self.transport.calls
                            if name == "acknowledge_agent_inbox_item"]
        self.assertEqual(acknowledgements, ["in_progress", "read"])

    # Ando's current shape: one inbox item per message, recovered by its exact
    # source message (apps/convex/src/agentInbox.ts readAgentInbox).
    def message_item(self, **overrides):
        return {
            **ITEM,
            "recovery": {
                "tool": "get_message",
                "arguments": {"message_id": "message-2"},
                "coverage": "current_message_and_reactions",
            },
            **overrides,
        }

    async def assert_item_failure_is_isolated(self, item, failed_tool, failed_message=None):
        original = self.transport.call
        unavailable = True
        second = self.message_item(
            event_id="inbox-next", message_id="message-next",
            recovery={"tool": "get_message", "arguments": {"message_id": "message-next"}},
        )

        async def failing_read(name, args):
            if name == "get_agent_inbox":
                return {"items": [item, second], "page": {"has_more": False}}
            if unavailable and name == failed_tool and (
                failed_message is None or args.get("message_id") == failed_message
            ):
                raise ToolError("Temporary backend error")
            return await original(name, args)

        self.transport.call = failing_read
        with self.assertLogs("plugin.inbox", "WARNING"):
            await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertTrue(self.state.completed("message:message-next"))
        states = [args["state"] for name, args in self.transport.calls
                  if name == "acknowledge_agent_inbox_item"
                  and args["event_id"] == item["event_id"]]
        self.assertEqual(states, ["in_progress"])
        sends = [args for name, args in self.transport.calls
                 if name in {"send_message", "reply_to_message"}]
        self.assertEqual(len(sends), 1)
        unavailable = False
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 2)
        states = [args["state"] for name, args in self.transport.calls
                  if name == "acknowledge_agent_inbox_item"
                  and args["event_id"] == item["event_id"]]
        self.assertEqual(states[-1], "handled")

    async def test_message_source_error_does_not_block_sweep(self):
        await self.assert_item_failure_is_isolated(
            self.message_item(), "get_message", "message-2"
        )

    async def test_message_thread_root_error_does_not_block_sweep(self):
        await self.assert_item_failure_is_isolated(
            self.message_item(thread_root_message_id="root"), "get_message", "root"
        )

    async def test_grouped_history_error_does_not_block_sweep(self):
        await self.assert_item_failure_is_isolated(
            copy.deepcopy(ITEM), "get_messages_by_time_range"
        )

    async def test_summary_thread_root_error_does_not_block_sweep(self):
        await self.assert_item_failure_is_isolated(
            self.summary_item(thread_root_message_id="root"), "get_message", "root"
        )

    async def test_check_back_thread_root_error_does_not_block_sweep(self):
        await self.assert_item_failure_is_isolated(
            self.check_back_item(thread_root_message_id="root"), "get_message", "root"
        )

    async def test_card_press_thread_root_error_does_not_block_sweep(self):
        await self.assert_item_failure_is_isolated(
            self.card_press_item(thread_root_message_id="root"), "get_message", "root"
        )

    async def test_sweep_keeps_setup_required_fatal(self):
        original = self.transport.call

        async def invalid_source(name, args):
            if name == "get_agent_inbox":
                return {"items": [self.message_item(), self.message_item(event_id="next")],
                        "page": {"has_more": False}}
            if name == "get_message":
                raise SetupRequired("Ando returned a different source message")
            return await original(name, args)

        self.transport.call = invalid_source
        with self.assertRaises(SetupRequired):
            await self.inbox.sweep()
        self.assertEqual(self.turns, [])
        states = [args["event_id"] for name, args in self.transport.calls
                  if name == "acknowledge_agent_inbox_item"]
        self.assertEqual(states, [ITEM["event_id"]])

    async def test_message_item_starts_a_turn_and_is_handled(self):
        item = self.message_item()
        original = self.transport.call

        async def per_message(name, args):
            if name == "get_agent_inbox" and not self.transport.archived:
                await original(name, args)
                return {
                    "items": [copy.deepcopy(item)],
                    "page": {"has_more": False},
                }
            return await original(name, args)

        self.transport.call = per_message
        with self.assertLogs("plugin.inbox", "INFO") as logs:
            await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.turns[0]["content"], "Hello")
        self.assertTrue(self.state.completed("message:message-2"))
        self.assertFalse(self.state.completed("message:message-1"))
        acknowledgements = [args["state"] for name, args in self.transport.calls
                            if name == "acknowledge_agent_inbox_item"]
        self.assertEqual(acknowledgements, ["in_progress", "handled"])
        self.assertNotIn(
            "get_messages_by_time_range", [name for name, _ in self.transport.calls]
        )
        self.assertTrue(any("handled" in line for line in logs.output))
        # The same message arriving live never regenerates.
        await self.inbox.on_event(event(message_id="message-2"))
        # A live event only wakes the worker; its sweep never regenerates.
        self.assertTrue(self.inbox.wanted.is_set())
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)

    async def test_message_item_reply_includes_root_and_answers_in_thread(self):
        original = self.transport.call

        async def threaded(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "message-2":
                result["data"]["thread_root_id"] = "root"
            return result

        self.transport.call = threaded
        await self.inbox.handle(self.message_item(type="reply"))
        self.assertIn('"id": "root"', self.turns[0]["content"])
        self.assertTrue(self.turns[0]["content"].endswith("Hello"))
        sends = [(name, args) for name, args in self.transport.calls
                 if name in {"send_message", "reply_to_message"}]
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0][0], "reply_to_message")
        self.assertEqual(sends[0][1]["message_id"], "message-2")
        self.assertFalse(self.state.completed("message:root"))

    def summary_item(self, **overrides):
        return {
            "event_id": "wait-1",
            "revision": "call-summary:9",
            "type": "call_summary_ready",
            "conversation_id": "conversation",
            "message_id": "message-2",
            "thread_root_message_id": None,
            "call_id": "call-1",
            "summary_status": "ready",
            "recovery": {"tool": "get_call", "arguments": {"call_id": "call-1"}},
            **overrides,
        }

    async def test_summary_ready_answers_an_already_answered_request_again(self):
        await self.inbox.handle(self.message_item())
        self.assertEqual(len(self.turns), 1)
        await self.inbox.handle_call_summary(self.summary_item())
        self.assertEqual(len(self.turns), 2)
        content = self.turns[1]["content"]
        self.assertIn("call-1", content)
        self.assertIn("summary is ready", content)
        self.assertTrue(content.endswith("Original request:\nHello"))
        self.assertTrue(self.state.completed("call-summary:wait-1"))
        acknowledgements = [
            (args["event_id"], args["state"]) for name, args in self.transport.calls
            if name == "acknowledge_agent_inbox_item"
        ]
        self.assertEqual(
            acknowledgements[-2:],
            [("wait-1", "in_progress"), ("wait-1", "handled")],
        )
        # Handled once: a repeat item never regenerates.
        await self.inbox.handle_call_summary(self.summary_item())
        self.assertEqual(len(self.turns), 2)

    async def test_failed_summary_tells_the_agent_it_will_not_arrive(self):
        await self.inbox.handle_call_summary(self.summary_item(summary_status="failed"))
        self.assertIn("failed", self.turns[0]["content"])

    async def test_summary_ready_without_a_request_is_read_without_a_turn(self):
        await self.inbox.handle_call_summary(self.summary_item(message_id=None))
        self.assertEqual(self.turns, [])
        states = [args["state"] for name, args in self.transport.calls
                  if name == "acknowledge_agent_inbox_item"]
        self.assertEqual(states, ["in_progress", "read"])

    async def test_summary_ready_with_revoked_recovery_is_retired(self):
        await self.inbox.handle_call_summary(self.summary_item(recovery=None))
        self.assertEqual(self.turns, [])
        self.assertFalse(any(name == "get_message" for name, _ in self.transport.calls))
        self.assertEqual(self.transport.calls[-1][1]["state"], "read")

    async def test_summary_source_refusal_does_not_block_other_inbox_work(self):
        original = self.transport.call
        async def revoked(name, args):
            if name == "get_agent_inbox":
                return {"items": [self.summary_item(message_id="revoked-request"), self.message_item()],
                        "page": {"has_more": False}}
            if name == "get_message" and args["message_id"] == "revoked-request":
                raise ToolError("Access denied")
            return await original(name, args)
        self.transport.call = revoked
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        states = [(args["event_id"], args["state"]) for name, args in self.transport.calls
                  if name == "acknowledge_agent_inbox_item"]
        self.assertNotIn(("wait-1", "read"), states)

    async def test_temporary_summary_source_error_is_retried_successfully(self):
        original = self.transport.call
        failed = False
        async def temporary(name, args):
            nonlocal failed
            if name == "get_message" and not failed:
                failed = True
                raise ToolError("Temporary backend error")
            return await original(name, args)
        self.transport.call = temporary
        with self.assertLogs("plugin.inbox", "WARNING"):
            await self.inbox.handle_call_summary(self.summary_item())
        self.assertEqual(self.turns, [])
        self.assertFalse(self.state.completed("call-summary:wait-1"))
        self.assertFalse(any(name == "acknowledge_agent_inbox_item" and args["state"] == "read"
                             for name, args in self.transport.calls))
        await self.inbox.handle_call_summary(self.summary_item())
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")

    async def test_forwarded_summary_preserves_its_read_arguments(self):
        await self.inbox.handle_call_summary(self.summary_item(recovery={"tool": "get_call", "arguments": {"call_id": "call-1", "forwarded_message_id": "forward-1"}}))
        self.assertIn('"forwarded_message_id": "forward-1"', self.turns[0]["content"])

    def check_back_item(self, **overrides):
        return {
            "event_id": "ando-inbox:check-back:v1:cbw_aut_1",
            "revision": "check-back:1",
            "type": "check_back_due",
            "conversation_id": "conversation",
            "message_id": "message-2",
            "thread_root_message_id": None,
            "reason": "See whether the deploy finished.",
            "recovery": {"tool": "get_message", "arguments": {"message_id": "message-2"}},
            **overrides,
        }

    async def test_due_check_back_runs_one_turn_on_its_message(self):
        original = self.transport.call

        async def due(name, args):
            if name == "get_agent_inbox":
                return {"items": [self.check_back_item()], "page": {"has_more": False}}
            return await original(name, args)

        self.transport.call = due
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        content = self.turns[0]["content"]
        self.assertIn("See whether the deploy finished.", content)
        self.assertIn("check-back you booked", content)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")
        # Handled once: the same item never runs a second turn.
        await self.inbox.handle_check_back(self.check_back_item())
        self.assertEqual(len(self.turns), 1)

    async def test_check_back_on_the_agents_own_message_runs_a_turn(self):
        original = self.transport.call

        async def own(name, args):
            result = await original(name, args)
            if name == "get_message":
                result["data"]["authorWorkspaceMembershipId"] = "agent"
                result["data"]["thread_root_id"] = None
            return result

        self.transport.call = own
        await self.inbox.handle_check_back(self.check_back_item())
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")

    async def test_quiet_check_back_is_handled_without_a_reply(self):
        async def quiet(ref, message, disabled):
            self.turns.append(message)

        self.delivery.dispatch = quiet
        await self.inbox.handle_check_back(self.check_back_item())
        self.assertEqual(len(self.turns), 1)
        self.assertFalse(any(name in {"send_message", "reply_to_message", "report_problem"}
                             for name, _ in self.transport.calls))
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")
        # A later sweep never reports it as an interrupted turn.
        await self.inbox.handle_check_back(self.check_back_item())
        self.assertEqual(len(self.turns), 1)

    async def test_ordinary_message_turn_still_requires_a_reply(self):
        async def quiet(ref, message, disabled):
            self.turns.append(message)

        self.delivery.dispatch = quiet
        with self.assertRaises(RuntimeError):
            await self.inbox.handle_call_summary(self.summary_item())

    async def test_check_back_without_access_is_retired(self):
        await self.inbox.handle_check_back(self.check_back_item(recovery=None))
        self.assertEqual(self.turns, [])
        self.assertEqual(self.transport.calls[-1][1]["state"], "read")

    def card_press_item(self, **overrides):
        return {
            "event_id": "cpw_whe_miniapp_action_invoked_1",
            "revision": "card-press:1",
            "type": "card_press",
            "conversation_id": "conversation",
            "message_id": "message-2",
            "thread_root_message_id": "message-2",
            "action_id": "request",
            "input_json": '{"note":"Need prod read access"}',
            "pressed_by_member_id": "human",
            "reason": '"Dana" pressed "request" on your card "Access requests".',
            "recovery": {"tool": "get_message", "arguments": {"message_id": "message-2"}},
            **overrides,
        }

    async def test_card_press_runs_one_turn_on_the_agents_card(self):
        original = self.transport.call

        async def pressed(name, args):
            if name == "get_agent_inbox":
                return {"items": [self.card_press_item()], "page": {"has_more": False}}
            result = await original(name, args)
            if name == "get_message":
                # The card is the agent's own message.
                result["data"]["authorWorkspaceMembershipId"] = "agent"
            return result

        self.transport.call = pressed
        await self.inbox.sweep()
        self.assertEqual(len(self.turns), 1)
        self.assertIn('pressed "request" on your card', self.turns[0]["content"])
        replies = [args for name, args in self.transport.calls if name == "reply_to_message"]
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0]["message_id"], "message-2")
        self.assertFalse(any(name == "send_message" for name, _ in self.transport.calls))
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")
        # Handled once: the same press never runs a second turn.
        await self.inbox.handle_card_press(self.card_press_item())
        self.assertEqual(len(self.turns), 1)

    async def test_card_press_from_a_member_outside_allowed_users_runs_no_turn(self):
        await self.inbox.handle_card_press(
            self.card_press_item(pressed_by_member_id="stranger")
        )
        self.assertEqual(self.turns, [])
        self.assertEqual(self.transport.calls[-1][1]["state"], "read")

    async def test_sweep_handles_summary_ready_items(self):
        original = self.transport.call
        handled = []

        async def ready(name, args):
            if name == "get_agent_inbox":
                return {"items": [] if handled else [self.summary_item()],
                        "page": {"has_more": False}}
            if name == "acknowledge_agent_inbox_item" and args["state"] == "handled":
                handled.append(args["event_id"])
            return await original(name, args)

        self.transport.call = ready
        await self.inbox.sweep()
        self.assertEqual(handled, ["wait-1"])
        self.assertEqual(len(self.turns), 1)

    async def test_unknown_recovery_tool_is_left_unread_with_a_warning(self):
        item = self.message_item(recovery={"tool": "get_future_context", "arguments": {}})
        with self.assertLogs("plugin.inbox", "WARNING") as logs:
            await self.inbox.handle(item)
            await self.inbox.handle(item)
        self.assertEqual(self.turns, [])
        self.assertEqual(
            [name for name, _ in self.transport.calls
             if name == "acknowledge_agent_inbox_item"],
            [],
        )
        self.assertEqual(len(logs.output), 1)
        self.assertIn("get_future_context", logs.output[0])

    async def test_unmentioned_agent_thread_reply_is_handled_without_starting_turn(self):
        self.delivery.allowed_users = {"*"}
        self.transport.member_types["other-agent"] = "agent"
        item = self.message_item(
            event_id="inbox-agent-reply",
            type="reply",
            message_id="msg-agent-ack",
            thread_root_message_id="root",
        )
        original = self.transport.call

        async def agent_reply(name, args):
            result = await original(name, args)
            if name == "get_message":
                result["data"]["authorWorkspaceMembershipId"] = "other-agent"
                result["data"]["thread_root_id"] = "root"
                result["data"]["content"] = "Sounds good, thanks!"
            return result

        self.transport.call = agent_reply
        await self.inbox.handle(item)
        self.assertEqual(self.turns, [])
        self.assertTrue(self.state.completed("message:msg-agent-ack"))
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")
        self.assertFalse(
            any(
                name in {"send_message", "reply_to_message", "report_problem"}
                for name, _ in self.transport.calls
            )
        )
        # Member lookup is cached across subsequent replies from the same agent.
        item2 = self.message_item(
            event_id="inbox-agent-reply-2",
            type="reply",
            message_id="msg-agent-ack-2",
            thread_root_message_id="root",
        )
        await self.inbox.handle(item2)
        member_lookups = [
            args for name, args in self.transport.calls if name == "get_workspace_member"
        ]
        self.assertEqual(member_lookups, [{"membership_id": "other-agent"}])

    async def test_agent_thread_reply_that_mentions_this_agent_still_runs_turn(self):
        self.delivery.allowed_users = {"*"}
        self.transport.member_types["other-agent"] = "agent"
        item = self.message_item(
            event_id="inbox-agent-mention-reply",
            type="reply",
            message_id="msg-agent-mention",
            thread_root_message_id="root",
        )
        original = self.transport.call

        async def mentioned(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "msg-agent-mention":
                result["data"]["authorWorkspaceMembershipId"] = "other-agent"
                result["data"]["thread_root_id"] = "root"
                result["data"]["content"] = "<!workspace_membership:agent|Loki> can you check staging?"
            return result

        self.transport.call = mentioned
        await self.inbox.handle(item)
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")

    async def test_agent_mention_item_still_runs_turn(self):
        self.delivery.allowed_users = {"*"}
        self.transport.member_types["other-agent"] = "agent"
        item = self.message_item(
            event_id="inbox-agent-mention",
            type="mention",
            message_id="msg-agent-mention",
            thread_root_message_id="root",
        )
        original = self.transport.call

        async def agent_mention(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "msg-agent-mention":
                result["data"]["authorWorkspaceMembershipId"] = "other-agent"
                result["data"]["thread_root_id"] = "root"
                result["data"]["content"] = "Please follow up on this."
            return result

        self.transport.call = agent_mention
        await self.inbox.handle(item)
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")

    async def test_human_thread_reply_still_runs_turn(self):
        self.delivery.allowed_users = {"*"}
        self.transport.member_types["human"] = "user"
        item = self.message_item(
            event_id="inbox-human-reply",
            type="reply",
            message_id="msg-human-reply",
            thread_root_message_id="root",
        )
        await self.inbox.handle(item)
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")

    async def test_member_lookup_failure_admits_thread_reply_normally(self):
        self.delivery.allowed_users = {"*"}
        item = self.message_item(
            event_id="inbox-unknown-author",
            type="reply",
            message_id="msg-unknown-author",
            thread_root_message_id="root",
        )
        original = self.transport.call

        async def no_member_tool(name, args):
            if name == "get_workspace_member":
                raise ToolError("unknown tool")
            return await original(name, args)

        self.transport.call = no_member_tool
        await self.inbox.handle(item)
        self.assertEqual(len(self.turns), 1)
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")

    async def test_silent_no_reply_turn_marks_inbox_item_handled_without_posting(self):
        async def silent(ref, message, disabled):
            self.turns.append(message)
            await self.delivery.send(self.delivery.chat_id(ref), "NO_REPLY")

        self.delivery.dispatch = silent
        await self.inbox.handle(self.message_item())
        self.assertEqual(len(self.turns), 1)
        self.assertTrue(self.state.completed("message:message-2"))
        self.assertEqual(self.transport.calls[-1][1]["state"], "handled")
        self.assertFalse(
            any(
                name in {"send_message", "reply_to_message", "report_problem"}
                for name, _ in self.transport.calls
            )
        )

    async def test_threaded_approval_reply_advances_seen_through_before_answering(self):
        original = self.transport.call

        async def threaded(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "message-approve":
                result["data"]["thread_root_id"] = "root"
                result["data"]["content"] = "/approve"
                result["data"]["created_at"] = "2026-01-01T00:00:01.000Z"
            return result

        self.transport.call = threaded
        self.delivery.active = {
            "event_id": "message:message-2",
            "message_id": "message-2",
            "conversation_id": "conversation",
            "thread_id": "root",
            "author_id": "human",
            "kind": "channel",
        }
        self.delivery.last_posted = "status-prompt"
        armed = ("message:message-2", ("", "status-prompt"))
        self.inbox.armed = armed

        async def approval(ref, message):
            async def answer():
                await self.delivery.send_status(
                    self.delivery.chat_id(self.delivery.active), "Approved"
                )

            return answer

        self.inbox.approval = approval
        item = {
            "event_id": "inbox-approve",
            "revision": "r1",
            "type": "reply",
            "conversation_id": "conversation",
            "message_id": "message-approve",
            "thread_root_message_id": "root",
            "recovery": {"tool": "get_message", "arguments": {}},
        }
        consumed = await self.inbox.answer_approval(item, armed)
        self.assertTrue(consumed)
        await self.delivery.send(self.delivery.chat_id(self.delivery.active), "Done")
        replies = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(len(replies), 2)
        self.assertEqual(replies[0]["seen_through_message_id"], "message-approve")
        self.assertEqual(replies[1]["seen_through_message_id"], "status-1")

    async def test_approval_under_a_top_level_request_advances_seen_through(self):
        # The reply to a top-level request starts a thread under it, so the
        # approval prompt and the member's answer sit in that thread.
        from plugin.protocol import message_reference

        original = self.transport.call

        async def threaded(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "message-approve":
                result["data"]["thread_root_id"] = "message-2"
                result["data"]["content"] = "/approve"
                result["data"]["created_at"] = "2026-01-01T00:00:01.000Z"
            return result

        self.transport.call = threaded
        ref = message_reference(
            {
                "payload": {
                    "id": "message:message-2",
                    "type": "message.created",
                    "workspace_id": "workspace",
                    "data": {
                        "object": {
                            "id": "message-2",
                            "conversation_id": "conversation",
                            "authorWorkspaceMembershipId": "human",
                        }
                    },
                    "related": {"thread_root_message_id": None},
                }
            },
            "workspace",
            "agent",
        )
        self.assertEqual(ref["thread_id"], "message-2")
        self.delivery.active = {**ref, "kind": "channel"}
        self.delivery.last_posted = "status-prompt"
        armed = ("message:message-2", ("", "status-prompt"))
        self.inbox.armed = armed

        async def approval(ref, message):
            async def answer():
                pass

            return answer

        self.inbox.approval = approval
        item = {
            "event_id": "inbox-approve",
            "revision": "r1",
            "type": "reply",
            "conversation_id": "conversation",
            "message_id": "message-approve",
            "thread_root_message_id": "message-2",
            "recovery": {"tool": "get_message", "arguments": {}},
        }
        self.assertTrue(await self.inbox.answer_approval(item, armed))
        await self.delivery.send(self.delivery.chat_id(self.delivery.active), "Done")
        replies = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual([args["message_id"] for args in replies], ["message-2"])
        self.assertEqual(replies[0]["seen_through_message_id"], "message-approve")

    async def test_threaded_rewake_seeds_seen_through_from_latest_fetched_reply(self):
        original = self.transport.call

        async def with_thread_replies(name, args):
            if name == "get_thread_replies":
                self.transport.calls.append((name, copy.deepcopy(args)))
                return {
                    "thread_root_message_id": "message-2",
                    "items": [
                        {"id": "reply-1", "content": "Earlier reply"},
                        {"id": "reply-2", "content": "Latest reply"},
                    ],
                    "page": {"has_more": False, "next_cursor": None},
                }
            result = await original(name, args)
            if name == "get_message":
                result["data"]["authorWorkspaceMembershipId"] = "agent"
            return result

        self.transport.call = with_thread_replies
        await self.inbox.handle_card_press(self.card_press_item())
        self.assertEqual(len(self.turns), 1)
        self.assertIn("Latest reply", self.turns[0]["content"])
        thread_reads = [
            args for name, args in self.transport.calls if name == "get_thread_replies"
        ]
        self.assertEqual(
            thread_reads, [{"message_id": "message-2", "latest": True, "limit": 20}]
        )
        replies = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0]["message_id"], "message-2")
        self.assertEqual(replies[0]["seen_through_message_id"], "reply-2")

    async def test_threaded_rewake_replay_uses_captured_seen_through_not_unseen_newer_replies(
        self,
    ):
        original = self.transport.call
        thread_items = [{"id": "reply-1", "content": "Seen reply"}]

        async def with_thread_replies(name, args):
            if name == "get_thread_replies":
                self.transport.calls.append((name, copy.deepcopy(args)))
                return {
                    "thread_root_message_id": "message-2",
                    "items": list(thread_items),
                    "page": {"has_more": False, "next_cursor": None},
                }
            result = await original(name, args)
            if name == "get_message":
                result["data"]["authorWorkspaceMembershipId"] = "agent"
            return result

        self.transport.call = with_thread_replies
        self.transport.fail_send = True
        with self.assertRaises(OSError):
            await self.inbox.handle_card_press(self.card_press_item())
        # A newer human reply arrives before replay; replay must not mask it.
        thread_items.append({"id": "human-2", "content": "Wait, hold on"})
        self.transport.fail_send = False
        await self.inbox.handle_card_press(self.card_press_item())
        self.assertEqual(len(self.turns), 1)
        replies = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(len(replies), 2)
        self.assertEqual(replies[0]["seen_through_message_id"], "reply-1")
        self.assertEqual(replies[1]["seen_through_message_id"], "reply-1")

    async def test_stale_pending_item_retires_when_current_recovery_is_revoked(self):
        stale = self.message_item()
        self.state.set("pending:inbox-1", json.dumps(stale))
        revoked = self.message_item(recovery=None)
        await self.inbox.handle(revoked)
        self.assertEqual(self.turns, [])
        self.assertFalse(any(name == "get_message" for name, _ in self.transport.calls))
        self.assertEqual(self.state.get("pending:inbox-1"), "")
        self.assertEqual(self.transport.calls[-1][1]["state"], "read")

    async def test_grouped_item_sets_wanted_for_immediate_followup_sweep(self):
        older = self.message_item(message_id="message-1")
        newer = self.message_item(message_id="message-2")
        self.state.set("pending:inbox-1", json.dumps(older))
        self.inbox.wanted.clear()
        await self.inbox.handle(newer)
        self.assertTrue(self.inbox.wanted.is_set())
        self.assertFalse(
            any(
                name == "acknowledge_agent_inbox_item" and args["state"] == "handled"
                for name, args in self.transport.calls
            )
        )

    async def test_grouped_unmentioned_agent_reply_sets_wanted_for_immediate_followup_sweep(
        self,
    ):
        original = self.transport.call

        async def agent_reply(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "message-1":
                result["data"]["authorWorkspaceMembershipId"] = "other-agent"
                result["data"]["thread_root_id"] = "root"
                result["data"]["content"] = "FYI update"
            return result

        self.transport.member_types["other-agent"] = "agent"
        self.transport.call = agent_reply
        older = self.message_item(
            type="reply", message_id="message-1", thread_root_message_id="root"
        )
        newer = self.message_item(
            type="reply", message_id="message-2", thread_root_message_id="root"
        )
        self.state.set("pending:inbox-1", json.dumps(older))
        self.inbox.wanted.clear()
        await self.inbox.handle(newer)
        self.assertEqual(self.turns, [])
        self.assertTrue(self.inbox.wanted.is_set())
        self.assertFalse(
            any(
                name == "acknowledge_agent_inbox_item" and args["state"] == "handled"
                for name, args in self.transport.calls
            )
        )


class ApprovalTransport(FakeTransport):
    """Inbox items in order: a request whose turn blocks on approval, then replies."""

    def __init__(self, content, types=None):
        super().__init__()
        self.connection = {"receiver_id": OWNER}
        self.handled = set()
        self.content = dict(content)
        # Item type by message id; Ando lists top-level channel messages that
        # mention no one as "notice".
        self.types = dict(types or {})

    async def call(self, name, args):
        if name == "get_agent_inbox":
            items = [
                {
                    "event_id": f"inbox-{message_id}",
                    "revision": "r1",
                    "type": self.types.get(message_id, "direct_message"),
                    "conversation_id": "conversation",
                    "message_id": message_id,
                    "thread_root_message_id": None,
                    "recovery": {"tool": "get_message", "arguments": {}},
                }
                for message_id in self.content
                if f"inbox-{message_id}" not in self.handled
            ]
            return {"items": items, "page": {"has_more": False}}
        if name == "acknowledge_agent_inbox_item":
            self.calls.append((name, copy.deepcopy(args)))
            if args["state"] == "handled":
                self.handled.add(args["event_id"])
            return {"status": "acknowledged", "execution_id": OWNER, "current_revision": "r2"}
        if name == "get_message":
            self.calls.append((name, copy.deepcopy(args)))
            return {
                "data": {
                    "id": args["message_id"],
                    "conversation_id": "conversation",
                    "authorWorkspaceMembershipId": "human",
                    "content": self.content[args["message_id"]],
                    "created_at": f"2026-01-01T00:00:0{args['message_id'].rsplit('-', 1)[-1]}.000Z",
                }
            }
        return await super().call(name, args)


class ApprovalReplyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state = DeliveryState(Path(self.tmp.name) / "state.sqlite3", "workspace", "agent")
        self.approved = asyncio.Event()
        self.turns = []
        self.answers = []

    def tearDown(self):
        self.state.close()
        self.tmp.cleanup()

    def receiver(
        self, transport, reply_after_prompt=None, wait=5, more_replies=(), next_prompt_reply=None,
        reply_before_prompt=None,
    ):
        from plugin.protocol import approval_command

        async def dispatch(ref, message, disabled):
            self.turns.append(message["content"])
            if len(self.turns) == 1:
                # Hermes posts its approval prompt and the member answers at
                # once, before the prompt is even armed.
                async def post():
                    if reply_before_prompt:
                        transport.content["message-early"] = reply_before_prompt
                    if reply_after_prompt:
                        transport.content["message-3"] = reply_after_prompt
                    for index, reply in enumerate(more_replies, 4):
                        transport.content[f"message-{index}"] = reply

                    delivery.status_messages["message-2"] = "2026-01-01T00:00:02.000Z"
                    return "message-2"

                await inbox.arm_approvals(post)
                inbox.wake()
                inbox.wake()  # a second wake during the scan is not lost
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self.approved.wait(), wait)
            await delivery.send(delivery.chat_id(ref), "Done")

        async def approval(ref, message):
            if approval_command(message["content"]) is None:
                return None

            async def answer():
                self.answers.append(message["content"])
                if next_prompt_reply and len(self.answers) == 1:
                    # Hermes runs on and posts its next prompt, which the
                    # member answers, before this answer returns.
                    async def post():
                        transport.content["message-9"] = next_prompt_reply

                        delivery.status_messages["message-8"] = "2026-01-01T00:00:08.000Z"
                        return "message-8"

                    await inbox.arm_approvals(post)
                    return
                self.approved.set()

            return answer

        delivery = MessageDelivery(
            transport, self.state, "workspace", "agent", ["human"], dispatch,
            credential_mode="invitation",
        )
        inbox = InboxRecovery(transport, delivery, approval)
        return inbox

    async def test_reply_after_the_prompt_reaches_the_blocked_turn(self):
        transport = ApprovalTransport({"message-1": "Send the email"})
        await self.receiver(transport, reply_after_prompt="/approve").sweep()
        # One turn, for the request; the approval never started its own.
        self.assertEqual(self.turns, ["Send the email"])
        self.assertTrue(self.approved.is_set())
        self.assertEqual(transport.handled, {"inbox-message-1", "inbox-message-3"})
        self.assertTrue(self.state.completed("message:message-3"))

    async def test_top_level_channel_reply_answers_the_prompt(self):
        # The member types /approve at the top of the channel instead of in
        # the prompt's thread. Ando lists it as a notice, which still answers.
        transport = ApprovalTransport(
            {"message-1": "Send the email"}, types={"message-3": "notice"}
        )
        inbox = self.receiver(transport, reply_after_prompt="/approve")
        await inbox.sweep()
        # A redelivered notice already consumed as approval cannot start a turn.
        transport.handled.discard("inbox-message-3")
        await inbox.sweep()
        self.assertTrue(self.state.completed("message:message-3"))
        self.assertEqual(self.turns, ["Send the email"])
        self.assertEqual(self.answers, ["/approve"])
        self.assertEqual(transport.handled, {"inbox-message-1", "inbox-message-3"})

    async def test_top_level_notice_that_is_not_an_approval_starts_its_own_turn(self):
        transport = ApprovalTransport(
            {"message-1": "Send the email"}, types={"message-3": "notice"}
        )
        inbox = self.receiver(transport, reply_after_prompt="also cc Dana", wait=0.05)
        await inbox.sweep()
        await inbox.sweep()
        self.assertFalse(self.approved.is_set())
        self.assertEqual(self.answers, [])
        self.assertEqual(self.turns, ["Send the email", "also cc Dana"])
        self.assertIn("inbox-message-3", transport.handled)

    async def test_read_and_reaction_notices_are_excluded_from_approval_replies(self):
        transport = ApprovalTransport({"message-1": "Send the email"})
        original = transport.call

        async def with_extra_notices(name, args):
            result = await original(name, args)
            if name == "get_agent_inbox":
                result["items"].extend([
                    {
                        "event_id": "inbox-read-approve",
                        "revision": "r1",
                        "type": "notice",
                        "handling_state": "read",
                        "conversation_id": "conversation",
                        "message_id": "message-read",
                        "thread_root_message_id": None,
                        "recovery": {"tool": "get_message", "arguments": {}},
                    },
                    {
                        "event_id": "inbox_item:agent:reaction:message-1",
                        "revision": "r1",
                        "type": "notice",
                        "handling_state": "unhandled",
                        "conversation_id": "conversation",
                        "message_id": "message-1",
                        "thread_root_message_id": None,
                        "recovery": {"tool": "get_message", "arguments": {}},
                    },
                ])
            return result

        transport.call = with_extra_notices
        inbox = self.receiver(transport)
        pending = await inbox.pending_replies("conversation")
        self.assertEqual([item["event_id"] for item in pending], ["inbox-message-1"])

    async def test_one_prompt_takes_one_reply(self):
        # Two approvals queued for one prompt. Hermes then waits on a second
        # command without posting a prompt Ando saw; "yes" must not approve it.
        transport = ApprovalTransport({"message-1": "Send the email"})
        inbox = self.receiver(
            transport, reply_after_prompt="/approve", more_replies=("yes",)
        )
        await inbox.sweep()
        self.assertEqual(self.answers, ["/approve"])
        # The extra "yes" is answered as an ordinary message after the turn.
        await inbox.sweep()
        self.assertEqual(self.turns, ["Send the email", "yes"])

    async def test_next_prompt_posted_during_an_answer_takes_its_reply(self):
        transport = ApprovalTransport({"message-1": "Send the email"})
        await self.receiver(
            transport, reply_after_prompt="/approve", next_prompt_reply="/deny"
        ).sweep()
        self.assertEqual(self.answers, ["/approve", "/deny"])
        self.assertEqual(self.turns, ["Send the email"])

    async def test_reply_waiting_before_the_prompt_never_approves(self):
        transport = ApprovalTransport({"message-1": "Send the email", "message-2": "yes"})
        await self.receiver(transport, wait=0.05).sweep()
        self.assertFalse(self.approved.is_set())
        # The earlier "yes" is answered as an ordinary message after the turn.
        self.assertEqual(self.turns, ["Send the email", "yes"])

    async def test_command_arriving_during_prompt_posting_cannot_approve(self):
        transport = ApprovalTransport({"message-1": "Send the email"})
        inbox = self.receiver(transport, wait=0.05, reply_before_prompt="/approve")
        original = transport.call

        async def posting(name, args):
            result = await original(name, args)
            if name == "get_message" and args["message_id"] == "message-early":
                result["data"]["created_at"] = "2026-01-01T00:00:01.500Z"
            return result

        transport.call = posting
        await inbox.sweep()
        self.assertFalse(self.approved.is_set())
        self.assertEqual(self.answers, [])

    async def test_prompt_is_armed_from_its_send_receipt_without_another_read(self):
        transport = ApprovalTransport({"message-1": "Send the email"})
        inbox = self.receiver(transport, reply_after_prompt="/approve")
        original = transport.call

        async def prompt_unreadable(name, args):
            if name == "get_message" and args["message_id"] == "message-2":
                raise ToolError("Unavailable", "internal_error")
            return await original(name, args)

        transport.call = prompt_unreadable
        await inbox.sweep()
        self.assertTrue(self.approved.is_set())
        self.assertEqual(self.answers, ["/approve"])

    async def test_ordinary_reply_waits_for_the_turn(self):
        transport = ApprovalTransport({"message-1": "Send the email"})
        inbox = self.receiver(transport, reply_after_prompt="also cc Dana", wait=0.05)
        await inbox.sweep()
        self.assertFalse(self.approved.is_set())
        # Its wake runs the worker's next sweep, which answers it in its own turn.
        self.assertTrue(inbox.wanted.is_set())
        await inbox.sweep()
        self.assertEqual(self.turns, ["Send the email", "also cc Dana"])


class ApprovalCommandTests(unittest.TestCase):
    def test_only_approval_replies_become_commands(self):
        from plugin.protocol import approval_command

        self.assertEqual(approval_command("approve"), "/approve")
        self.assertEqual(approval_command(" Approve  always "), "/approve always")
        self.assertEqual(approval_command("/approve"), "/approve")
        self.assertEqual(approval_command("/deny too risky"), "/deny too risky")
        for text in (None, "", "approve it please", "/restart", "yes, but later"):
            self.assertIsNone(approval_command(text))
