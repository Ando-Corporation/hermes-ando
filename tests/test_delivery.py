import asyncio
import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from plugin.delivery import INTERRUPTED_NOTICE, MessageDelivery
from plugin.protocol import (
    SetupRequired,
    verify_identity,
    verify_ticket,
    verify_workspace_info,
)
from plugin.state import DeliveryState
from plugin.transport import ToolError, receive_socket
from server_fixtures import conversation_directory

CHANNEL_ONE = "00000000-0000-4000-8000-0000000000a1"
CHANNEL_TWO = "00000000-0000-4000-8000-0000000000a2"


def event(event_id="event-1", message_id="message-1", thread=None, conversation_id="conversation"):
    return {
        "type": "event",
        "envelope_id": f"envelope-{event_id}",
        "cursor": "UNSAFE-EVENT-CURSOR",
        "payload": {
            "id": event_id,
            "type": "message.created",
            "workspace_id": "workspace",
            "data": {
                "object": {
                    "id": message_id,
                    "conversation_id": conversation_id,
                    "authorWorkspaceMembershipId": "human",
                }
            },
            "related": {"thread_root_message_id": thread},
        },
    }


class FakeTransport:
    def __init__(self, conversation_id="conversation"):
        self.conversation_id = conversation_id
        self.calls = []
        self.fail_send = False
        self.posted = 0
        self.preferences = {"disabled_tool_ids": [], "tools": []}
        self.member_types = {}

    async def call(self, name, args):
        self.calls.append((name, copy.deepcopy(args)))
        if name == "share_agent_resources":
            return copy.deepcopy(self.preferences)
        if name == "list_conversations":
            return conversation_directory(self.conversation_id)
        if name == "get_message":
            return {
                "data": {
                    "id": args["message_id"],
                    "conversation_id": self.conversation_id,
                    "authorWorkspaceMembershipId": "human",
                    "content": "Hello",
                }
            }
        if name == "get_workspace_member":
            membership_id = args["membership_id"]
            return {
                "data": {
                    "membership_id": membership_id,
                    "principal_type": self.member_types.get(membership_id, "user"),
                }
            }
        if name == "get_thread_replies":
            return {
                "thread_root_message_id": args["message_id"],
                "items": [],
                "page": {"has_more": False, "next_cursor": None},
            }
        if name in {"send_message", "reply_to_message"}:
            if self.fail_send and "idempotency_key" in args:
                raise OSError("uncertain network result")
            if "idempotency_key" not in args:
                self.posted += 1
                return {
                    "message_id": f"status-{self.posted}",
                    "created_at": 1767225600000 + self.posted,
                }
            return {"message_id": "reply-1"}
        if name in {"edit_message", "delete_message"}:
            return {"ok": True, "message_id": args["message_id"]}
        if name == "report_problem":
            # An Ando server from before report_problem refuses the call.
            raise ToolError("Ando report_problem failed; review the connection in Ando")
        raise AssertionError(name)


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "state.sqlite3"
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport = FakeTransport()
        self.dispatch_count = 0

    def tearDown(self):
        self.state.close()
        self.tmp.cleanup()

    def delivery(self, dispatch=None):
        async def default_dispatch(ref, message, disabled):
            self.dispatch_count += 1
            await delivery.send(delivery.chat_id(ref), "Hello back")

        delivery = MessageDelivery(
            self.transport,
            self.state,
            "workspace",
            "agent",
            ["human"],
            dispatch or default_dispatch,
        )
        return delivery

    async def test_duplicate_delivery_after_restart_does_not_run_or_send_again(self):
        await self.delivery().handle(event())
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        await self.delivery().handle(event())
        self.assertEqual(self.dispatch_count, 1)
        self.assertEqual(
            len([call for call in self.transport.calls if call[0] == "reply_to_message"]), 1
        )

    async def test_uncertain_write_retries_identical_content_and_key_without_regeneration(
        self,
    ):
        self.transport.fail_send = True
        with self.assertRaises(OSError):
            await self.delivery().handle(event())
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport.fail_send = False
        await self.delivery().handle(event())
        sends = [args for name, args in self.transport.calls if name == "reply_to_message"]
        self.assertEqual(sends[0], sends[1])
        self.assertEqual(self.dispatch_count, 1)
        self.assertTrue(self.state.completed("event-1"))

    async def test_top_level_message_is_answered_in_its_own_thread(self):
        # A new channel or DM message gets its reply as a thread under it,
        # never as a separate message in the conversation.
        await self.delivery().handle(event())
        names = {name for name, _ in self.transport.calls}
        self.assertNotIn("send_message", names)
        sends = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual([args["message_id"] for args in sends], ["message-1"])
        self.assertNotIn("conversation_id", sends[0])

    async def test_thread_reply_answers_its_own_message_not_the_root(self):
        # Ando holds a reply when the thread moved on after the message it
        # names. Naming the root would count the message being answered.
        delivery = self.delivery()
        await delivery.handle(event(thread="root"))
        await delivery.handle(event("event-2", "message-2", thread="root"))
        sends = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(
            [args["message_id"] for args in sends], ["message-1", "message-2"]
        )
        self.assertNotEqual(sends[0]["idempotency_key"], sends[1]["idempotency_key"])

    async def test_later_thread_posts_name_this_turns_own_posts_as_seen(self):
        # Ando holds a thread reply when anything was posted after the message
        # it answers, so part two would wait forever on part one, and the
        # answer on the turn's own status line.
        async def status_then_two_parts(ref, message, disabled):
            chat = delivery.chat_id(ref)
            await delivery.send_status(chat, "⏳ Working — 3 min")
            await delivery.send(chat, "Part one")
            await delivery.send(chat, "Part two")

        delivery = self.delivery(status_then_two_parts)
        await delivery.handle(event(thread="root"))
        sends = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ]
        self.assertEqual(
            [args.get("seen_through_message_id") for args in sends],
            [None, "status-1", "reply-1"],
        )
        await delivery.handle(event("event-2", "message-2", thread="root"))
        next_turn = [
            args for name, args in self.transport.calls if name == "reply_to_message"
        ][3]
        self.assertNotIn("seen_through_message_id", next_turn)

    async def test_part_two_after_a_restart_still_names_the_sent_part_one(self):
        async def two_parts(ref, message, disabled):
            chat = delivery.chat_id(ref)
            await delivery.send(chat, "Part one")
            await delivery.send(chat, "Part two")

        delivery = self.delivery(two_parts)
        original = self.transport.call

        async def fail_part_two(name, args):
            if args.get("markdown_content") == "Part two":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise OSError("uncertain network result")
            return await original(name, args)

        self.transport.call = fail_part_two
        with self.assertRaises(OSError):
            await delivery.handle(event(thread="root"))
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport.call = original
        delivery = self.delivery(two_parts)
        await delivery.handle(event(thread="root"))
        part_two = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message" and args["markdown_content"] == "Part two"
        ]
        self.assertEqual(len(part_two), 2)
        self.assertEqual(part_two[0], part_two[1])
        self.assertEqual(part_two[1]["seen_through_message_id"], "reply-1")
        self.assertEqual(
            len(
                [
                    args
                    for name, args in self.transport.calls
                    if name == "reply_to_message"
                    and args["markdown_content"] == "Part one"
                ]
            ),
            1,
        )
        self.assertTrue(self.state.completed("event-1"))

    async def test_legacy_three_part_replay_without_saved_seen_through_advances_past_all_confirmed_parts(
        self,
    ):
        # An unfinished turn persisted before seen_through was stored can have
        # multiple confirmed parts and a pending final part with no saved
        # watermark. Replay must advance past every confirmed part.
        self.state.begin("event-1")
        self.state.prepare_reply(
            "event-1",
            0,
            "reply_to_message",
            {"message_id": "message-1", "markdown_content": "Part one"},
        )
        self.state.sent("event-1", 0, "reply-1")
        self.state.prepare_reply(
            "event-1",
            1,
            "reply_to_message",
            {"message_id": "message-1", "markdown_content": "Part two"},
        )
        self.state.sent("event-1", 1, "reply-2")
        self.state.prepare_reply(
            "event-1",
            2,
            "reply_to_message",
            {"message_id": "message-1", "markdown_content": "Part three"},
        )
        self.assertIsNone(self.state.get("seen_through:event-1"))

        await self.delivery().handle(event(thread="root"))

        sends = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message"
        ]
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0]["markdown_content"], "Part three")
        self.assertEqual(sends[0]["seen_through_message_id"], "reply-2")
        self.assertTrue(self.state.completed("event-1"))

    async def test_status_post_after_confirmed_part_preserves_newer_seen_through_on_replay(
        self,
    ):
        async def part_one_status_then_part_two(ref, message, disabled):
            chat = delivery.chat_id(ref)
            await delivery.send(chat, "Part one")
            await delivery.send_status(chat, "Still working...")
            await delivery.send(chat, "Part two")

        delivery = self.delivery(part_one_status_then_part_two)
        original = self.transport.call

        async def fail_part_two(name, args):
            if args.get("markdown_content") == "Part two":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise OSError("connection lost")
            return await original(name, args)

        self.transport.call = fail_part_two
        with self.assertRaises(OSError):
            await delivery.handle(event(thread="root"))
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport.call = original
        delivery = self.delivery(part_one_status_then_part_two)
        await delivery.handle(event(thread="root"))
        part_two = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message"
            and args.get("markdown_content") == "Part two"
        ]
        self.assertEqual(len(part_two), 2)
        self.assertEqual(part_two[0]["seen_through_message_id"], "status-1")
        self.assertEqual(part_two[1]["seen_through_message_id"], "status-1")
        self.assertTrue(self.state.completed("event-1"))

    async def test_status_post_before_disconnect_preserves_seen_through_on_replay(self):
        async def status_then_answer(ref, message, disabled):
            chat = delivery.chat_id(ref)
            await delivery.send_status(chat, "Working...")
            await delivery.send(chat, "Final answer")

        delivery = self.delivery(status_then_answer)
        original = self.transport.call

        async def fail_final(name, args):
            if args.get("markdown_content") == "Final answer":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise OSError("connection lost")
            return await original(name, args)

        self.transport.call = fail_final
        with self.assertRaises(OSError):
            await delivery.handle(
                event(thread="root"), seen_through_message_id="prior-reply"
            )
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport.call = original
        delivery = self.delivery(status_then_answer)
        await delivery.handle(
            event(thread="root"), seen_through_message_id="prior-reply"
        )
        finals = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message"
            and args.get("markdown_content") == "Final answer"
        ]
        self.assertEqual(len(finals), 2)
        self.assertEqual(finals[0]["seen_through_message_id"], "status-1")
        self.assertEqual(finals[1]["seen_through_message_id"], "status-1")
        self.assertTrue(self.state.completed("event-1"))

    async def test_status_post_before_attachment_disconnect_preserves_seen_through_on_replay(
        self,
    ):
        with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as handle:
            handle.write(b"\x89PNG\r\n\x1a\n" + b"\x00" * 16)
            image_path = Path(handle.name)
        self.addCleanup(lambda: image_path.unlink(missing_ok=True))

        async def status_then_file(ref, message, disabled):
            chat = delivery.chat_id(ref)
            await delivery.send_status(chat, "Uploading...")
            await delivery.send_files(chat, [(str(image_path), "chart.png")], "Here it is")

        delivery = self.delivery(status_then_file)
        original = self.transport.call

        async def fail_upload_once(name, args):
            if name == "upload_attachment":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise asyncio.CancelledError("gateway restart mid-upload")
            return await original(name, args)

        self.transport.call = fail_upload_once
        with self.assertRaises(asyncio.CancelledError):
            await delivery.handle(
                event(thread="root"), seen_through_message_id="prior-reply"
            )
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")

        async def ready_upload(name, args):
            if name == "upload_attachment":
                self.transport.calls.append((name, copy.deepcopy(args)))
                return {"file_id": "file-1", "status": "ready", "upload": None}
            return await original(name, args)

        self.transport.call = ready_upload
        delivery = self.delivery(status_then_file)
        await delivery.handle(
            event(thread="root"), seen_through_message_id="prior-reply"
        )
        replies = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message" and args.get("file_ids") == ["file-1"]
        ]
        self.assertEqual(len(replies), 1)
        self.assertEqual(replies[0]["seen_through_message_id"], "status-1")
        self.assertTrue(self.state.completed("event-1"))

    async def test_mark_seen_through_persists_approval_reply_across_reconnect(self):
        async def approval_then_answer(ref, message, disabled):
            chat = delivery.chat_id(ref)
            delivery.mark_seen_through("approval-1")
            await delivery.send(chat, "Approved and done")

        delivery = self.delivery(approval_then_answer)
        original = self.transport.call

        async def fail_once(name, args):
            if args.get("markdown_content") == "Approved and done":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise OSError("connection lost")
            return await original(name, args)

        self.transport.call = fail_once
        with self.assertRaises(OSError):
            await delivery.handle(event(thread="root"))
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport.call = original
        delivery = self.delivery(approval_then_answer)
        await delivery.handle(event(thread="root"))
        finals = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message"
            and args.get("markdown_content") == "Approved and done"
        ]
        self.assertEqual(len(finals), 2)
        self.assertEqual(finals[0]["seen_through_message_id"], "approval-1")
        self.assertEqual(finals[1]["seen_through_message_id"], "approval-1")
        self.assertTrue(self.state.completed("event-1"))

    def thread_moves_on(self, times=1):
        """Another member posts before each of the next replies; Ando holds
        them until the reply names that member's message as seen."""
        original = self.transport.call
        thread = []

        async def call(name, args):
            if name == "get_thread_replies":
                self.transport.calls.append((name, copy.deepcopy(args)))
                return {
                    "items": [
                        {"id": message_id, "content": f"Posted {message_id}"}
                        for message_id in thread
                    ]
                }
            if name == "reply_to_message":
                if len(thread) < times:
                    thread.append(f"newer-{len(thread) + 1}")
                if thread and args.get("seen_through_message_id") != thread[-1]:
                    self.transport.calls.append((name, copy.deepcopy(args)))
                    raise ToolError("Held", "conflict", "newer_thread_messages")
            return await original(name, args)

        self.transport.call = call

    def replies_sent(self):
        return [
            (args["markdown_content"], args.get("seen_through_message_id"))
            for name, args in self.transport.calls
            if name == "reply_to_message"
        ]

    def recording(self, *answers):
        """A Hermes that gives one list of reply parts per turn."""
        prompts = []

        async def dispatch(ref, message, disabled):
            prompts.append(message["content"])
            for part in answers[len(prompts) - 1]:
                await delivery.send(delivery.chat_id(ref), part)

        delivery = self.delivery(dispatch)
        return delivery, prompts

    def restart(self):
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")

    async def test_a_held_reply_is_answered_again_with_the_newer_messages(self):
        # Several agents asked at once: whoever posts first gets the others
        # held, and no later wake brings those back.
        self.thread_moves_on()
        delivery, prompts = self.recording(["My status", "Second part"], ["My status, again"])
        await delivery.handle(event(thread="root"))
        self.assertEqual(
            self.replies_sent(), [("My status", None), ("My status, again", "newer-1")]
        )
        self.assertIn("Posted newer-1", prompts[1])
        self.assertIn("My status\n\nSecond part", prompts[1])
        self.assertIn("Hello", prompts[1])
        self.assertTrue(self.state.completed("event-1"))
        await delivery.handle(event(thread="root"))
        self.assertEqual(len(prompts), 2)

    async def test_a_top_level_message_with_a_newer_reply_is_answered_again(self):
        self.thread_moves_on()
        delivery, _ = self.recording(["First"], ["Second"])
        await delivery.handle(event())
        self.assertEqual(self.replies_sent()[-1], ("Second", "newer-1"))
        self.assertIn(
            ("get_thread_replies", {"message_id": "message-1", "latest": True, "limit": 20}),
            self.transport.calls,
        )

    async def test_a_second_answer_held_too_is_posted(self):
        self.thread_moves_on(times=2)
        delivery, prompts = self.recording(["First"], ["Second"])
        await delivery.handle(event(thread="root"))
        self.assertEqual(
            self.replies_sent(),
            [("First", None), ("Second", "newer-1"), ("Second", "newer-2")],
        )
        self.assertEqual(len(prompts), 2)
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_thread_that_never_settles_gives_up_without_blocking_the_inbox(self):
        self.thread_moves_on(times=100)
        delivery, prompts = self.recording(["First"], ["Second"])
        with self.assertRaises(ToolError):
            await delivery.handle(event(thread="root"))
        self.restart()
        await self.delivery().handle(event(thread="root"))
        self.assertEqual(len(prompts), 2)
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_held_status_posts_past_newer_messages_and_still_holds_the_final_reply(
        self,
    ):
        self.thread_moves_on()
        prompts = []
        status_ids = []

        async def dispatch(ref, message, disabled):
            prompts.append(message["content"])
            chat = delivery.chat_id(ref)
            if len(prompts) == 1:
                status_ids.append(await delivery.send_status(chat, "Approve command?"))
                self.assertEqual(
                    delivery.status_messages, {"status-1": "2026-01-01T00:00:00.001Z"}
                )
                self.assertIsNone(delivery.last_posted)
                self.assertIsNone(self.state.get("seen_through:event-1"))
                await delivery.send(chat, "First answer")
            else:
                await delivery.send(chat, "Updated answer")

        delivery = self.delivery(dispatch)
        await delivery.handle(event(thread="root"))
        self.assertEqual(status_ids, ["status-1"])
        self.assertEqual(
            self.replies_sent(),
            [
                ("Approve command?", None),
                ("Approve command?", "newer-1"),
                ("First answer", None),
                ("Updated answer", "newer-1"),
            ],
        )
        self.assertEqual(len(prompts), 2)
        self.assertIn("Posted newer-1", prompts[1])
        self.assertIn("First answer", prompts[1])
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_held_status_retries_until_the_thread_settles_and_raises_if_not(self):
        self.thread_moves_on(times=2)

        async def dispatch(ref, message, disabled):
            chat = delivery.chat_id(ref)
            if ref["event_id"] == "event-1":
                status_id = await delivery.send_status(chat, "Approve command?")
                self.assertEqual(status_id, "status-1")
                await delivery.send(chat, "First")
            else:
                await delivery.send(chat, "Second")

        delivery = self.delivery(dispatch)
        await delivery.handle(event(thread="root"))
        self.assertEqual(
            self.replies_sent(),
            [
                ("Approve command?", None),
                ("Approve command?", "newer-1"),
                ("Approve command?", "newer-2"),
                ("First", None),
                ("Second", "newer-2"),
            ],
        )

        self.thread_moves_on(times=100)

        async def unsettled(ref, message, disabled):
            await delivery_unsettled.send_status(delivery_unsettled.chat_id(ref), "Approve?")

        delivery_unsettled = self.delivery(unsettled)
        with self.assertRaises(ToolError) as raised:
            await delivery_unsettled.handle(event("event-2", "message-2", thread="root"))
        self.assertEqual(raised.exception.reason, "newer_thread_messages")
        self.assertIsNone(self.state.get("seen_through:event-2"))

    async def test_the_second_answer_may_stay_silent(self):
        self.thread_moves_on()
        delivery, _ = self.recording(["First"], ["NO_REPLY"])
        await delivery.handle(event(thread="root"))
        self.assertEqual(self.replies_sent(), [("First", None)])
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_later_part_held_after_the_first_posted_still_posts(self):
        delivery, prompts = self.recording(["Part one", "Part two"])
        send = delivery.send

        async def newer_after_part_one(chat_id, content):
            result = await send(chat_id, content)
            if content == "Part one":
                self.thread_moves_on()
            return result

        delivery.send = newer_after_part_one
        await delivery.handle(event(thread="root"))
        self.assertEqual(
            self.replies_sent(),
            [("Part one", None), ("Part two", "reply-1"), ("Part two", "newer-1")],
        )
        self.assertEqual(len(prompts), 1)
        self.assertTrue(self.state.completed("event-1"))

    async def test_files_sent_after_a_held_text_reach_the_second_answer(self):
        prompts = []

        async def dispatch(ref, message, disabled):
            prompts.append(message["content"])
            chat = delivery.chat_id(ref)
            await delivery.send(chat, "Report")
            if len(prompts) == 1:
                await delivery.send_files(chat, [("/tmp/report.pdf", None)], "Chart")

        self.thread_moves_on()
        delivery = self.delivery(dispatch)
        await delivery.handle(event(thread="root"))
        self.assertIn("Report\n\nChart\n\nMEDIA:/tmp/report.pdf", prompts[1])
        self.assertNotIn("upload_attachment", [name for name, _ in self.transport.calls])

    async def test_a_prepared_reply_held_after_a_restart_is_answered_again(self):
        self.transport.fail_send = True
        with self.assertRaises(OSError):
            await self.delivery().handle(event(thread="root"))
        self.transport.fail_send = False
        self.thread_moves_on()
        self.restart()
        delivery, prompts = self.recording(["Hello again"])
        await delivery.handle(event(thread="root"))
        self.assertIn("Hello back", prompts[0])
        self.assertEqual(self.replies_sent()[-1], ("Hello again", "newer-1"))
        self.assertTrue(self.state.completed("event-1"))

    async def test_every_held_part_survives_a_restart_before_the_second_answer(self):
        async def dispatch(ref, message, disabled):
            chat = delivery.chat_id(ref)
            await delivery.send(chat, "Report")
            await delivery.send(chat, "Second part")
            await delivery.send_files(chat, [("/tmp/report.pdf", None)], "Chart")

        self.thread_moves_on()
        working = self.transport.call

        async def thread_unreadable(name, args):
            if name == "get_thread_replies":
                raise OSError("disconnected")
            return await working(name, args)

        self.transport.call = thread_unreadable
        delivery = self.delivery(dispatch)
        with self.assertRaises(OSError):
            await delivery.handle(event(thread="root"))
        self.assertFalse(self.state.completed("event-1"))
        self.transport.call = working
        self.restart()
        delivery, prompts = self.recording(["Report again"])
        await delivery.handle(event(thread="root"))
        self.assertIn(
            "Report\n\nSecond part\n\nChart\n\nMEDIA:/tmp/report.pdf", prompts[0]
        )
        self.assertEqual(
            self.replies_sent(), [("Report", None), ("Report again", "newer-1")]
        )
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_restart_during_the_second_answer_does_not_run_it_twice(self):
        self.thread_moves_on()

        async def dispatch(ref, message, disabled):
            if ref["event_id"] == "event-1:held":
                raise OSError("gateway stopped")
            await delivery.send(delivery.chat_id(ref), "First")

        delivery = self.delivery(dispatch)
        with self.assertRaises(OSError):
            await delivery.handle(event(thread="root"))
        self.assertFalse(self.state.completed("event-1"))
        self.restart()
        await self.delivery().handle(event(thread="root"))
        self.assertEqual(self.dispatch_count, 0)
        self.assertEqual(self.replies_sent()[-1], (INTERRUPTED_NOTICE, "newer-1"))
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_refused_prepared_reply_is_retired_not_replayed_forever(self):
        # A reply to a deleted message is refused the same way on every replay.
        # Raising would stop the inbox at this item on every reconnect.
        self.transport.fail_send = True
        with self.assertRaises(OSError):
            await self.delivery().handle(event(thread="root"))
        self.transport.fail_send = False
        original = self.transport.call

        async def target_gone(name, args):
            if name == "reply_to_message" and args["message_id"] == "message-1":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise ToolError("Gone", "not_found")
            return await original(name, args)

        self.transport.call = target_gone
        self.restart()
        await self.delivery().handle(event(thread="root"))
        self.assertTrue(self.state.completed("event-1"))
        await self.delivery().handle(event(thread="root"))
        await self.delivery().handle(event("event-2", "message-2", thread="root"))
        sends = [
            args["message_id"]
            for name, args in self.transport.calls
            if name == "reply_to_message"
        ]
        self.assertEqual(sends, ["message-1", "message-1", "message-2"])
        self.assertEqual(self.dispatch_count, 2)

    async def test_a_temporary_backend_error_keeps_the_prepared_reply(self):
        # Only a refusal the frozen reply meets on every replay retires it. An
        # internal error can clear, so the reply waits and posts once it does.
        original = self.transport.call
        failing = True

        async def backend_down(name, args):
            if failing and name == "reply_to_message":
                self.transport.calls.append((name, copy.deepcopy(args)))
                raise ToolError(
                    "Ando reply_to_message failed; review the connection in Ando",
                    "internal_error",
                )
            return await original(name, args)

        self.transport.call = backend_down
        with self.assertRaises(ToolError):
            await self.delivery().handle(event(thread="root"))
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        with self.assertRaises(ToolError):
            await self.delivery().handle(event(thread="root"))
        self.assertFalse(self.state.completed("event-1"))
        failing = False
        await self.delivery().handle(event(thread="root"))
        self.assertTrue(self.state.completed("event-1"))
        self.assertEqual(self.state.replies("event-1")[0][3], "reply-1")
        self.assertEqual(self.dispatch_count, 1)

    async def test_a_reply_reaches_hermes_with_the_message_it_quotes(self):
        seen = []

        async def dispatch(ref, message, disabled):
            seen.append(message["content"])
            await delivery.send(delivery.chat_id(ref), "Hello back")

        original = self.transport.call

        async def call(name, args):
            result = await original(name, args)
            if name == "get_message":
                result["data"]["content"] = "did you submit it?"
                result["data"]["replied_to"] = {
                    "message_id": "earlier",
                    "author_id": "agent",
                    "author_name": "Grok",
                    "content": "Ando still has no Ramp vendor page",
                    "content_truncated": False,
                    "quote": "Ramp vendor page",
                    "deleted": False,
                }
            return result

        self.transport.call = call
        delivery = self.delivery(dispatch)
        await delivery.handle(event())
        self.assertEqual(len(seen), 1)
        self.assertIn("from Grok", seen[0])
        self.assertIn("> Ando still has no Ramp vendor page", seen[0])
        self.assertIn("> Ramp vendor page", seen[0])
        self.assertTrue(seen[0].endswith("Reply:\ndid you submit it?"))

    async def test_turn_admission_without_reply_never_completes_event(self):
        async def no_reply(*_):
            pass

        with self.assertRaisesRegex(RuntimeError, "without a confirmed"):
            await self.delivery(no_reply).handle(event())
        self.assertFalse(self.state.completed("event-1"))

    async def test_explicit_no_reply_completes_event_silently_without_posting(self):
        async def silent(ref, message, disabled):
            self.dispatch_count += 1
            result = await delivery.send(delivery.chat_id(ref), "  NO_REPLY\n")
            self.assertIsNone(result)

        delivery = self.delivery(silent)
        await delivery.handle(event())
        self.assertEqual(self.dispatch_count, 1)
        self.assertTrue(self.state.completed("event-1"))
        self.assertEqual(self.state.replies("event-1"), [])
        self.assertFalse(
            any(
                name in {"send_message", "reply_to_message", "report_problem"}
                for name, _ in self.transport.calls
            )
        )
        # Re-delivering the same event after silent completion neither regenerates nor reports an interruption.
        await delivery.handle(event())
        self.assertEqual(self.dispatch_count, 1)

    async def test_no_reply_for_wrong_chat_id_is_refused(self):
        async def wrong_chat(ref, message, disabled):
            await delivery.send("workspace/agent/other", "NO_REPLY")

        delivery = self.delivery(wrong_chat)
        with self.assertRaises(SetupRequired):
            await delivery.handle(event())
        self.assertFalse(self.state.completed("event-1"))

    async def test_status_stays_out_of_the_outbox_and_is_not_the_reply(self):
        async def status_only(ref, message, disabled):
            await delivery.send_status(delivery.chat_id(ref), "⏳ Working — 3 min")

        delivery = self.delivery(status_only)
        with self.assertRaisesRegex(RuntimeError, "without a confirmed"):
            await delivery.handle(event())
        self.assertEqual(self.state.replies("event-1"), [])
        self.assertFalse(self.state.completed("event-1"))
        self.assertEqual(self.transport.posted, 1)

    async def test_restart_resends_only_the_prepared_reply_never_a_status(self):
        async def status_then_reply(ref, message, disabled):
            self.dispatch_count += 1
            chat = delivery.chat_id(ref)
            await delivery.send_status(chat, "⏳ Working — 3 min")
            await delivery.send(chat, "Hello back")

        delivery = self.delivery(status_then_reply)
        self.transport.fail_send = True
        with self.assertRaises(OSError):
            await delivery.handle(event())
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")
        self.transport.fail_send = False
        delivery = self.delivery(status_then_reply)
        await delivery.handle(event())
        replies = [
            args
            for name, args in self.transport.calls
            if name == "reply_to_message" and "idempotency_key" in args
        ]
        self.assertEqual(len(replies), 2)
        self.assertEqual(replies[0], replies[1])
        self.assertEqual(self.transport.posted, 1)
        self.assertEqual(self.dispatch_count, 1)
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_keyed_status_is_edited_in_place(self):
        async def heartbeats(ref, message, disabled):
            chat = delivery.chat_id(ref)
            for minutes in (3, 6, 9):
                await delivery.send_status(chat, f"⏳ Working — {minutes} min", key="beat")
            await delivery.send(chat, "Done")

        delivery = self.delivery(heartbeats)
        await delivery.handle(event())
        self.assertEqual(self.transport.posted, 1)
        edits = [args for name, args in self.transport.calls if name == "edit_message"]
        self.assertEqual(
            edits,
            [
                {"message_id": "status-1", "markdown_content": "⏳ Working — 6 min"},
                {"message_id": "status-1", "markdown_content": "⏳ Working — 9 min"},
            ],
        )

    async def test_edit_and_delete_reach_only_this_turns_status_messages(self):
        refused = []

        async def try_everything(ref, message, disabled):
            chat = delivery.chat_id(ref)
            status = await delivery.send_status(chat, "⏳ Working")
            reply = await delivery.send(chat, "Hello back")
            await delivery.edit_status(chat, status, "⏳ Still working")
            for attempt in (
                delivery.edit_status(chat, reply, "rewritten reply"),
                delivery.edit_status(chat, "someone-else", "x"),
                delivery.edit_status("workspace/agent/other", status, "x"),
                delivery.delete_status(chat, reply),
            ):
                with self.assertRaises(SetupRequired):
                    await attempt
                refused.append(True)
            await delivery.delete_status(chat, status)
            with self.assertRaises(SetupRequired):
                await delivery.edit_status(chat, status, "after delete")

        delivery = self.delivery(try_everything)
        await delivery.handle(event())
        self.assertEqual(len(refused), 4)
        changed = [
            (name, args["message_id"])
            for name, args in self.transport.calls
            if name in {"edit_message", "delete_message"}
        ]
        self.assertEqual(
            changed, [("edit_message", "status-1"), ("delete_message", "status-1")]
        )
        # The turn is over: nothing it posted can be changed any more.
        with self.assertRaises(SetupRequired):
            await delivery.edit_status("workspace/agent/conversation", "status-1", "late")

    async def test_wrong_workspace_fails_before_any_tool_call(self):
        frame = event()
        frame["payload"]["workspace_id"] = "other"
        with self.assertRaises(SetupRequired):
            await self.delivery().handle(frame)
        self.assertEqual(self.transport.calls, [])

    async def test_self_and_nonallowlisted_senders_do_not_start_model(self):
        for author in ["agent", "stranger"]:
            frame = event(author)
            frame["payload"]["data"]["object"]["authorWorkspaceMembershipId"] = author
            await self.delivery().handle(frame)
        self.assertEqual(self.dispatch_count, 0)
        self.assertEqual(self.transport.calls, [])

    async def test_tool_preferences_are_refetched_before_followup(self):
        delivery = self.delivery()
        await delivery.handle(event())
        self.transport.preferences = {
            "disabled_tool_ids": ["ando:send"],
            "tools": [
                {
                    "id": "ando:send",
                    "name": "reply_to_message",
                    "description": "Reply in Ando",
                    "enabled": False,
                }
            ],
        }
        with self.assertRaisesRegex(SetupRequired, "replies are disabled"):
            await delivery.handle(event("event-2", "message-2"))
        self.assertEqual(self.dispatch_count, 1)
        self.assertFalse(self.state.started("event-2"))
        self.assertFalse(self.state.completed("event-2"))

    async def test_cross_conversation_send_during_a_turn_is_rejected(self):
        refused = []

        async def elsewhere(ref, message, disabled):
            with self.assertRaises(SetupRequired):
                await delivery.send("workspace/agent/another-conversation", "hi")
            refused.append(True)
            await delivery.send(delivery.chat_id(ref), "Hello back")

        delivery = self.delivery(elsewhere)
        await delivery.handle(event())
        self.assertEqual(refused, [True])
        self.assertFalse(
            [call for call in self.transport.calls if call[0] == "send_message"]
        )
    async def test_send_outside_a_turn_posts_a_new_top_level_message(self):
        delivery = self.delivery()
        message_id = await delivery.send(f"workspace/agent/{CHANNEL_ONE}", "Daily report")
        self.assertEqual(message_id, "status-1")
        self.assertIn(
            ("send_message", {"conversation_id": CHANNEL_ONE, "markdown_content": "Daily report"}),
            self.transport.calls,
        )
        self.assertFalse(
            [call for call in self.transport.calls if call[0] == "reply_to_message"]
        )

    async def test_top_level_posts_refetch_the_send_toggle(self):
        delivery = self.delivery()
        tool = {
            "id": "ando:send",
            "name": "send_message",
            "description": "Post in Ando",
            "enabled": True,
        }
        self.transport.preferences = {"disabled_tool_ids": [], "tools": [tool]}
        await delivery.send(CHANNEL_ONE, "Before disabling")
        self.transport.preferences = {
            "disabled_tool_ids": ["ando:send"],
            "tools": [{**tool, "enabled": False}],
        }
        with self.assertRaisesRegex(SetupRequired, "posting is disabled"):
            await delivery.send(CHANNEL_ONE, "Must not post")
        posts = [args for name, args in self.transport.calls if name == "send_message"]
        self.assertEqual([args["markdown_content"] for args in posts], ["Before disabling"])

        self.transport.preferences = {"disabled_tool_ids": [], "tools": [tool]}
        await delivery.send(CHANNEL_ONE, "After enabling")
        posts = [args for name, args in self.transport.calls if name == "send_message"]
        self.assertEqual(
            [args["markdown_content"] for args in posts],
            ["Before disabling", "After enabling"],
        )
        preference_reads = [name for name, _ in self.transport.calls if name == "share_agent_resources"]
        self.assertEqual(len(preference_reads), 3)
        self.assertEqual(self.dispatch_count, 0)

    async def test_top_level_post_accepts_a_bare_conversation_id(self):
        await self.delivery().send(CHANNEL_TWO, "Hi team")
        self.assertIn(
            ("send_message", {"conversation_id": CHANNEL_TWO, "markdown_content": "Hi team"}),
            self.transport.calls,
        )

    async def test_proactive_destinations_reject_aliases_before_any_server_call(self):
        for target in ("#reports", "reports", "workspace/agent/#reports"):
            with self.subTest(target=target), self.assertRaisesRegex(SetupRequired, "conversation UUID"):
                await self.delivery().post_proactive(target, "Report", thread_id="root")
        self.assertEqual(self.transport.calls, [])

    async def test_proactive_destination_preserves_the_stored_uuid_spelling(self):
        await self.delivery().post_proactive(CHANNEL_ONE.upper(), "Report")
        posts = [args for name, args in self.transport.calls if name == "send_message"]
        self.assertEqual(posts, [{"conversation_id": CHANNEL_ONE.upper(), "markdown_content": "Report"}])

    async def test_top_level_post_refuses_another_agents_chat(self):
        with self.assertRaises(SetupRequired):
            await self.delivery().send(f"workspace/other-agent/{CHANNEL_ONE}", "x")
        self.assertFalse(
            [call for call in self.transport.calls if call[0] == "send_message"]
        )

    async def test_top_level_post_respects_allowed_conversations(self):
        delivery = self.delivery()
        delivery.allowed_conversations = {CHANNEL_ONE}
        with self.assertRaises(SetupRequired):
            await delivery.send(CHANNEL_TWO, "x")
        await delivery.send(CHANNEL_ONE, "ok")
        posts = [args for name, args in self.transport.calls if name == "send_message"]
        self.assertEqual([args["conversation_id"] for args in posts], [CHANNEL_ONE])

    async def test_silent_reply_outside_a_turn_posts_nothing(self):
        self.assertIsNone(await self.delivery().send(CHANNEL_ONE, "NO_REPLY"))
        self.assertFalse(
            [call for call in self.transport.calls if call[0] == "send_message"]
        )

    async def test_proactive_send_with_thread_id_posts_to_the_named_chat_and_thread(self):
        message_id = await self.delivery().send(
            CHANNEL_ONE, "Daily KPI update", thread_id="root-msg-1"
        )
        self.assertEqual(message_id, "status-1")
        self.assertEqual(
            [args for name, args in self.transport.calls if name == "send_message"],
            [{"conversation_id": CHANNEL_ONE, "thread_root_message_id": "root-msg-1",
              "markdown_content": "Daily KPI update"}],
        )
        self.assertFalse(any(name == "reply_to_message" for name, _ in self.transport.calls))

    async def test_proactive_send_with_thread_id_enforces_allowed_conversations(self):
        delivery = MessageDelivery(
            self.transport,
            self.state,
            "workspace",
            "agent",
            ["human"],
            None,
            allowed_conversations=[CHANNEL_ONE],
        )
        with self.assertRaisesRegex(SetupRequired, "allowed_conversations"):
            await delivery.send(
                CHANNEL_TWO, "Daily KPI update", thread_id="root-msg-other"
            )
        self.assertEqual(self.transport.calls, [])

    async def test_invalid_thread_target_never_falls_back_to_a_top_level_post(self):
        for thread_id in ("", " ", 123, False):
            with self.subTest(thread_id=thread_id), self.assertRaises(ValueError):
                await self.delivery().send(CHANNEL_ONE, "Report", thread_id=thread_id)
        self.assertEqual(self.transport.calls, [])

    async def test_threaded_proactive_post_obeys_send_toggle(self):
        self.transport.preferences = {
            "disabled_tool_ids": ["ando:send"],
            "tools": [{"id": "ando:send", "name": "send_message",
                       "description": "Post in Ando", "enabled": False}],
        }
        with self.assertRaisesRegex(SetupRequired, "posting is disabled"):
            await self.delivery().send(CHANNEL_ONE, "Report", thread_id="root")
        self.assertEqual([name for name, _ in self.transport.calls], ["share_agent_resources"])

    async def test_thread_send_refusal_is_not_retried_as_a_top_level_post(self):
        from unittest.mock import AsyncMock

        self.transport.call = AsyncMock(side_effect=[
            {"disabled_tool_ids": [], "tools": []},
            ToolError("Target is outside the named chat", "validation_error"),
        ])
        with self.assertRaises(ToolError):
            await self.delivery().send(CHANNEL_ONE, "Report", thread_id="other-root")
        self.assertEqual(self.transport.call.await_count, 2)
        self.assertEqual(self.transport.call.call_args.args, (
            "send_message", {"conversation_id": CHANNEL_ONE, "markdown_content": "Report",
                             "thread_root_message_id": "other-root"},
        ))


    async def test_disabled_host_tool_prevents_generation_entirely(self):
        self.transport.preferences = {
            "disabled_tool_ids": ["hermes:terminal"],
            "tools": [
                {
                    "id": "hermes:terminal",
                    "name": "terminal",
                    "description": "Run a command",
                    "enabled": False,
                }
            ],
        }
        with self.assertRaisesRegex(SetupRequired, "cannot filter per turn"):
            await self.delivery().handle(event())
        self.assertEqual(self.dispatch_count, 0)
        self.assertFalse(self.state.started("event-1"))

    async def test_malformed_preferences_never_start_generation(self):
        tool = {
            "id": "ando:send",
            "name": "send_message",
            "description": "Reply in Ando",
            "enabled": False,
        }
        invalid = [
            None,
            [],
            {},
            {"tools": []},
            {"disabled_tool_ids": None, "tools": []},
            {"disabled_tool_ids": "ando:send", "tools": []},
            {"disabled_tool_ids": [1], "tools": []},
            {"disabled_tool_ids": [""], "tools": []},
            {"disabled_tool_ids": []},
            {"disabled_tool_ids": [], "tools": [None]},
            {"disabled_tool_ids": ["ando:send"], "tools": []},
            {"disabled_tool_ids": ["send_message"], "tools": []},
            {"disabled_tool_ids": [], "tools": [tool]},
            {"disabled_tool_ids": ["ando:send"], "tools": [{**tool, "enabled": True}]},
            {"disabled_tool_ids": ["ando:send"], "tools": [{**tool, "name": 1}]},
            {
                "disabled_tool_ids": ["ando:send"],
                "tools": [{**tool, "description": None}],
            },
            {
                "disabled_tool_ids": ["ando:send"],
                "tools": [tool, {**tool, "name": "get_message"}],
            },
        ]
        for index, preferences in enumerate(invalid):
            event_id = f"malformed-{index}"
            with self.subTest(preferences=preferences):
                self.transport.preferences = preferences
                with self.assertRaisesRegex(
                    SetupRequired, "malformed tool preferences"
                ):
                    await self.delivery().handle(event(event_id))
                self.assertFalse(self.state.started(event_id))
                self.assertFalse(self.state.completed(event_id))
        self.assertEqual(self.dispatch_count, 0)
        self.assertTrue(
            all(name == "share_agent_resources" for name, _ in self.transport.calls)
        )

    async def crash_then_restart(self):
        async def crash_before_reply(*_):
            self.dispatch_count += 1
            raise RuntimeError("tool may have run before crash")

        with self.assertRaises(RuntimeError):
            await self.delivery(crash_before_reply).handle(event())
        self.state.close()
        self.state = DeliveryState(self.path, "workspace", "agent")

    async def test_interrupted_generation_tells_the_member_once_instead_of_repeating_tools(
        self,
    ):
        await self.crash_then_restart()
        await self.delivery().handle(event())
        await self.delivery().handle(event())
        self.assertEqual(self.dispatch_count, 1)
        sends = [args for name, args in self.transport.calls if name == "reply_to_message"]
        self.assertEqual(len(sends), 1)
        self.assertIn("Send it again", sends[0]["markdown_content"])
        self.assertIn("idempotency_key", sends[0])
        self.assertTrue(self.state.completed("event-1"))

    async def test_interrupted_generation_reports_a_problem_card_when_ando_offers_it(
        self,
    ):
        await self.crash_then_restart()
        reported = []
        call = self.transport.call

        async def with_report_problem(name, args):
            if name == "report_problem":
                self.transport.calls.append((name, copy.deepcopy(args)))
                reported.append(args)
                return {"state": "reported", "message_id": "problem-1"}
            return await call(name, args)

        self.transport.call = with_report_problem
        await self.delivery().handle(event())
        await self.delivery().handle(event())
        self.assertEqual(self.dispatch_count, 1)
        self.assertEqual(len(reported), 1)
        self.assertEqual(reported[0]["kind"], "crashed")
        self.assertEqual(reported[0]["conversation_id"], "conversation")
        self.assertEqual(
            [name for name, _ in self.transport.calls if name == "reply_to_message"], []
        )
        self.assertTrue(self.state.completed("event-1"))

    async def test_a_lost_problem_report_is_retried_not_doubled_with_text(self):
        await self.crash_then_restart()
        attempts = []
        call = self.transport.call

        async def answer_lost_once(name, args):
            if name == "report_problem":
                self.transport.calls.append((name, copy.deepcopy(args)))
                attempts.append(args)
                if len(attempts) == 1:
                    raise OSError("uncertain network result")
                # Ando already posted the card and returns the same one.
                return {"state": "reported", "message_id": "problem-1"}
            return await call(name, args)

        self.transport.call = answer_lost_once
        with self.assertRaises(OSError):
            await self.delivery().handle(event())
        self.assertFalse(self.state.completed("event-1"))
        await self.delivery().handle(event())
        self.assertEqual(len(attempts), 2)
        self.assertEqual(
            [name for name, _ in self.transport.calls if name == "reply_to_message"], []
        )
        self.assertTrue(self.state.completed("event-1"))

    async def test_reviewed_recovery_before_restart_retries_the_turn(self):
        await self.crash_then_restart()
        self.state.retry_after_review("event-1")
        await self.delivery().handle(event())
        self.assertEqual(self.dispatch_count, 2)
        sends = [args for name, args in self.transport.calls if name == "reply_to_message"]
        self.assertEqual([args["markdown_content"] for args in sends], ["Hello back"])

    async def test_a_turn_already_running_is_not_answered_twice(self):
        started = asyncio.Event()
        finish = asyncio.Event()

        async def slow(ref, message, disabled):
            self.dispatch_count += 1
            started.set()
            await finish.wait()
            await delivery.send(delivery.chat_id(ref), "Hello back")

        delivery = self.delivery(slow)
        first = asyncio.create_task(delivery.handle(event()))
        await started.wait()
        await delivery.handle(event())
        finish.set()
        await first
        sends = [args for name, args in self.transport.calls if name == "reply_to_message"]
        self.assertEqual([args["markdown_content"] for args in sends], ["Hello back"])

    async def test_recovery_cannot_clear_frozen_or_completed_reply(self):
        await self.delivery().handle(event())
        with self.assertRaises(ValueError):
            self.state.retry_after_review("event-1")

    async def test_incoming_turn_reads_context_after_an_inflight_proactive_post(self):
        self.transport.conversation_id = CHANNEL_ONE
        delivery = self.delivery()
        posting, finish = asyncio.Event(), asyncio.Event()
        confirmed = False
        original_call = self.transport.call

        async def call(name, args):
            nonlocal confirmed
            if name == "send_message":
                posting.set()
                await finish.wait()
                result = await original_call(name, args)
                confirmed = True
                return result
            if name == "get_message":
                self.assertTrue(confirmed, "The turn read context before the proactive write finished")
            return await original_call(name, args)

        self.transport.call = call
        report = asyncio.create_task(delivery.post_proactive(CHANNEL_ONE, "Report"))
        await asyncio.wait_for(posting.wait(), 5)
        turn = asyncio.create_task(delivery.handle(event(conversation_id=CHANNEL_ONE)))
        # Give admission a turn while the earlier network write is still pending.
        await asyncio.sleep(0)
        finish.set()
        await asyncio.wait_for(asyncio.gather(report, turn), 5)
        self.assertTrue(self.state.completed("event-1"))

    def test_state_cannot_be_reused_for_another_agent(self):
        with self.assertRaises(ValueError):
            DeliveryState(self.path, "workspace", "another-agent")

    async def test_invitation_allowlist_keeps_message_dedup_identity(self):
        delivery = self.delivery()
        delivery.credential_mode = "invitation"
        await delivery.handle(event("live", "message-1"))
        await delivery.handle(event("recovery", "message-1"))
        self.assertEqual(self.dispatch_count, 1)
        self.assertTrue(self.state.completed("message:message-1"))



class FakeSocket:
    def __init__(self, frames):
        self.frames = frames
        self.sent = []

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.frames:
            raise StopAsyncIteration
        return json.dumps(self.frames.pop(0))

    async def send(self, text):
        self.sent.append(json.loads(text))



class ProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def test_event_cursor_is_never_persisted_and_ack_waits_for_handler(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = DeliveryState(Path(tmp) / "state", "workspace", "agent")
            state.set("cursor", "initial")
            socket = FakeSocket(
                [
                    event(),
                    {
                        "type": "acknowledged",
                        "envelope_id": "envelope-event-1",
                        "resume_cursor": "confirmed",
                    },
                ]
            )

            async def handle(_):
                self.assertEqual(state.get("cursor"), "initial")
                self.assertEqual(socket.sent, [])
                await asyncio.sleep(0)

            await receive_socket(socket, state, handle)
            self.assertEqual(state.get("cursor"), "confirmed")
            self.assertEqual(socket.sent, [{"envelope_id": "envelope-event-1"}])
            state.close()

    async def test_failed_handler_nacks_and_preserves_resume_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = DeliveryState(Path(tmp) / "state", "workspace", "agent")
            state.set("cursor", "safe")
            socket = FakeSocket([event()])

            async def handle(_):
                raise RuntimeError("runtime failed")

            with self.assertRaises(RuntimeError):
                await receive_socket(socket, state, handle)
            self.assertEqual(state.get("cursor"), "safe")
            self.assertEqual(socket.sent[0]["error"]["code"], "handler_failed")
            state.close()

    async def test_planned_rotation_uses_server_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = DeliveryState(Path(tmp) / "state", "workspace", "agent")
            socket = FakeSocket(
                [
                    {
                        "type": "disconnect",
                        "reason": "connection_max_age",
                        "resume_cursor": "rotation",
                        "retry_after_seconds": 2,
                    }
                ]
            )
            self.assertEqual(await receive_socket(socket, state, None), 2)
            self.assertEqual(state.get("cursor"), "rotation")
            state.close()

    def test_identity_and_ticket_are_pinned_to_the_requested_agent(self):
        identity = {
            "identity": {
                "identity_type": "agent",
                "workspace_id": "workspace",
                "workspace_membership_id": "agent",
                "display_name": "Ada",
            }
        }
        verify_identity(identity, "workspace", "agent", "Ada")
        with self.assertRaises(SetupRequired):
            verify_identity(identity, "workspace", "other")
        ticket = {
            "url": "wss://mcp.ando.so/link?ticket=secret",
            "protocol": "ando.realtime.v1",
            "resume_cursor": "safe",
            "subscriptions": [
                {"target": {"id": "agent", "type": "workspace_membership"}}
            ],
        }
        verify_ticket(ticket, "https://mcp.ando.so", "agent")
        ticket["url"] = "wss://other.invalid/link?ticket=secret"
        with self.assertRaises(SetupRequired):
            verify_ticket(ticket, "https://mcp.ando.so", "agent")

    def test_reconnect_rejects_missing_or_changed_installer(self):
        info = {
            "workspace": {"workspace_id": "workspace"},
            "installed_by": {"workspace_membership_id": "installer"},
        }
        verify_workspace_info(info, "workspace", "installer")
        for installer in [None, {"workspace_membership_id": "stranger"}]:
            with self.assertRaises(SetupRequired):
                verify_workspace_info(
                    {**info, "installed_by": installer}, "workspace", "installer"
                )

    def test_retry_after_review_rejects_pending_uploads(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = DeliveryState(Path(tmp) / "state.sqlite3", "workspace", "agent")
            try:
                state.begin("event-upload")
                state.prepare_upload("event-upload", 0, '{"files": ["a.png"]}')
                with self.assertRaisesRegex(ValueError, "without a prepared reply"):
                    state.retry_after_review("event-upload")
                self.assertTrue(state.started("event-upload"))
            finally:
                state.close()


if __name__ == "__main__":
    unittest.main()
