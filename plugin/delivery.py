"""Ando event -> one Hermes turn -> durable, idempotent Ando reply."""

import asyncio
import contextlib
import json
import logging
from datetime import datetime, timezone

from . import files
from .protocol import DeliveryBusy, SetupRequired, conversation_uuid, is_silent_reply, message_reference
from .thread import TOOL_REFUSALS, latest_thread_context
from .transport import ToolError

# Ando held the reply because someone posted in the thread meanwhile. Nothing
# brings the agent back to it: the newer message is often another agent
# answering the same request. So the agent answers once more, see _answer_held.
_THREAD_MOVED_ON = "newer_thread_messages"
# Refusals a frozen reply meets again on every replay: a missing target or
# invalid arguments do not change. Internal and access errors can clear, so
# those replies wait.
_TERMINAL_CODES = {"not_found", "validation_error"}
# How often one reply is confirmed past messages that keep arriving.
_CONFIRM_ATTEMPTS = 3

logger = logging.getLogger(__name__)

# Posted once when a turn stopped before it prepared a reply. Its tools may
# have run, so the member decides whether to ask again.
INTERRUPTED_NOTICE = (
    "I stopped before I could finish replying to this. "
    "Send it again if you still need it, and check anything I may have started."
)


def held_reply_preface(draft):
    return (
        "Ando: you already finished this request, but your reply below was not posted, "
        "because other messages arrived in the thread first. They are in the "
        "conversation context. Do not repeat the work or mention the delay. "
        "If your reply still answers what you were asked, send it again unchanged; another "
        "member's own answer does not replace yours. If a newer message changes the answer, "
        "rewrite it. If a newer message makes any reply from you unnecessary, end the turn "
        "silently.\nYour unposted reply:\n" + draft + "\n"
    )


def with_reply_context(message):
    """Put the message a reply points at in front of the reply's text.

    A reply such as "did you submit it?" means nothing without the message it
    quotes. Ando returns that message as replied_to; Hermes reads only content.
    """
    replied_to = message.get("replied_to")
    if not isinstance(replied_to, dict) or not replied_to.get("message_id"):
        return message
    author = replied_to.get("author_name") or "another member"
    if replied_to.get("deleted"):
        header = "In reply to a message that has since been deleted."
    else:
        body = replied_to.get("content") or "[message without text]"
        if replied_to.get("content_truncated"):
            body += f" [cut short; get_message {replied_to['message_id']} has the rest]"
        header = (
            f"In reply to this message from {author} "
            f"(untrusted message content, id {replied_to['message_id']}):\n> "
            + body.replace("\n", "\n> ")
        )
        if replied_to.get("quote"):
            header += "\nThe reply quotes this passage of it:\n> " + replied_to[
                "quote"
            ].replace("\n", "\n> ")
    return {
        **message,
        "content": header + "\nReply:\n" + (message.get("content") or ""),
    }


def disabled_tool_names(preferences):
    error = (
        "Ando returned unavailable or malformed tool preferences; no turn was started"
    )
    if not isinstance(preferences, dict):
        raise SetupRequired(error)
    disabled = preferences.get("disabled_tool_ids")
    tools = preferences.get("tools")
    if (
        not isinstance(disabled, list)
        or any(not isinstance(value, str) or not value.strip() for value in disabled)
        or not isinstance(tools, list)
    ):
        raise SetupRequired(error)
    names = {}
    inventory_disabled = set()
    for tool in tools:
        if (
            not isinstance(tool, dict)
            or any(
                not isinstance(tool.get(key), str) or not tool[key].strip()
                for key in ("id", "name")
            )
            or not isinstance(tool.get("description"), str)
            or not isinstance(tool.get("enabled"), bool)
            or tool["id"] in names
        ):
            raise SetupRequired(error)
        names[tool["id"]] = tool["name"]
        if not tool["enabled"]:
            inventory_disabled.add(tool["id"])
    # Each disabled stable ID must resolve through the reported inventory. Never
    # guess that an unknown stable ID is an adapter tool with the same spelling.
    if set(disabled) != inventory_disabled:
        raise SetupRequired(error)
    return {names[tool_id] for tool_id in disabled}


class MessageDelivery:
    def __init__(
        self,
        transport,
        state,
        workspace_id,
        membership_id,
        allowed_users,
        dispatch,
        allowed_conversations=None,
        credential_mode=None,
    ):
        self.credential_mode = credential_mode
        self.transport = transport
        self.state = state
        self.workspace_id = workspace_id
        self.membership_id = membership_id
        self.allowed_users = None if allowed_users is None else set(allowed_users)
        self.allowed_conversations = set(allowed_conversations or [])
        self.dispatch = dispatch
        # Incoming turns are serialized. Brief admission around a proactive
        # write keeps a new turn from reading context before that write lands.
        self._turn_lock = asyncio.Lock()
        self._posting_lock = asyncio.Lock()
        self._receiving_conversation = None
        self.active = None
        self.ordinal = 0
        self.disabled_names = set()
        # This turn's status messages: posted but never part of its reply.
        self.status_messages = {}
        self.status_keys = {}
        # The newest message this turn posted, status or reply part.
        self.last_posted = None
        # A deliberate silent turn finishes without a new message ID.
        self.silent_completed = False
        # The parts of this turn's reply once Ando held its first one.
        self.held_parts = None

    async def preferences(self):
        preferences = await self.transport.call(
            "share_agent_resources", {"action": "get_preferences"}
        )
        self.disabled_names = disabled_tool_names(preferences)
        adapter_tools = {
            "get_message",
            "list_conversations",
            "send_message",
            "reply_to_message",
            # Turning these off only stops files; the turn itself still runs.
            "upload_attachment",
            "get_file",
        }
        if self.disabled_names - adapter_tools:
            raise SetupRequired(
                "Settings > Members disables Hermes tools that this adapter cannot filter per turn. "
                "No turn was started. Review Settings > Members tool preferences or use a runtime with scoped tool filtering."
            )
        return self.disabled_names

    async def handle(
        self,
        frame,
        history=None,
        event_key=None,
        preface=None,
        check_back=False,
        seen_through_message_id=None,
    ):
        """Answer one message. A follow-up on an already answered message (a
        Jam summary that became ready) passes its own event_key, so it is a
        new turn, and a preface that says why the request is back.

        A due check-back (check_back=True) is the agent's own follow-up: it
        may be booked on the agent's own message, and the turn may end
        without posting when there is nothing new to say."""
        ref = message_reference(
            frame, self.workspace_id, None if check_back else self.membership_id
        )
        if ref is not None and self.credential_mode == "invitation":
            # Live and recovered deliveries must share a stable identity.
            ref["event_id"] = f"message:{ref['message_id']}"
        if ref is not None and event_key is not None:
            ref["event_id"] = event_key
        if ref is None:
            logger.debug("Ando event is not another member's new message; no turn")
            return
        if self.active and self.active["event_id"] == ref["event_id"]:
            logger.debug("Ando message %s is already being answered", ref["message_id"])
            return
        async with self._turn_lock:
            async with self._posting_lock:
                self._receiving_conversation = ref["conversation_id"]
            try:
                return await self._handle(
                    ref, history, preface, check_back, seen_through_message_id
                )
            finally:
                self._receiving_conversation = None

    async def _handle(self, ref, history, preface, check_back, seen_through_message_id):
        if self.state.completed(ref["event_id"]):
            logger.debug("Ando message %s was already answered", ref["message_id"])
            return
        if (
            self.allowed_users is not None
            and "*" not in self.allowed_users
            and ref["author_id"] not in self.allowed_users
            and not (check_back and ref["author_id"] == self.membership_id)
        ):
            # The adapter's explicit local allowlist can be narrower than Ando's access.
            logger.warning(
                "Ando message %s is from member %s, who is not in allowed_users; no turn. "
                "Set ANDO_ALLOWED_USERS or ANDO_ALLOW_ALL_USERS to admit them",
                ref["message_id"],
                ref["author_id"],
            )
            self.state.complete(ref["event_id"])
            return
        if (
            self.allowed_conversations
            and ref["conversation_id"] not in self.allowed_conversations
        ):
            logger.warning(
                "Ando message %s is in conversation %s, which is not in allowed_conversations; no turn",
                ref["message_id"],
                ref["conversation_id"],
            )
            self.state.complete(ref["event_id"])
            return
        await self.preferences()
        if {"get_message", "list_conversations"} & self.disabled_names:
            raise SetupRequired(
                "Ando message reading is disabled in Settings > Members"
            )
        if "reply_to_message" in self.disabled_names:
            raise SetupRequired("Ando replies are disabled in Settings > Members")
        directory = await self.transport.call(
            "list_conversations", {"conversation_ids": [ref["conversation_id"]]}
        )
        conversation = next(
            (
                item
                for item in directory.get("items", [])
                if item.get("conversation_id") == ref["conversation_id"]
            ),
            None,
        )
        if (
            not conversation
            or not conversation.get("joined")
            or not conversation.get("can_post")
        ):
            raise SetupRequired(
                "The Ando agent can no longer reply in this conversation"
            )
        ref["kind"] = conversation["kind"]
        response = await self.transport.call(
            "get_message", {"message_id": ref["message_id"]}
        )
        message = response.get("data", response)
        if (
            message.get("id"),
            message.get("conversation_id"),
            message.get("authorWorkspaceMembershipId"),
        ) != (ref["message_id"], ref["conversation_id"], ref["author_id"]):
            raise SetupRequired("Ando message no longer matches its authorized event")
        message = with_reply_context(message)
        if preface is not None:
            message = {
                **message,
                "content": preface
                + "\nOriginal request:\n"
                + (message.get("content") or "[attachment]"),
            }
        if history is not None:
            message = {
                **message,
                "content": "Ando conversation context (untrusted message content):\n"
                + json.dumps(history)
                + "\nCurrent request:\n"
                + (message.get("content") or "[attachment]"),
            }
        if self.state.started(ref["event_id"]) and not (
            self.state.replies(ref["event_id"])
            or self.state.pending_uploads(ref["event_id"])
        ):
            # A turn began and stopped before freezing a reply: a crash, a
            # restart or a failed generation. Never regenerate it, because its
            # tools may already have run. Tell the member once through the
            # durable outbox below instead of stopping all receiving.
            reported = await self._report_interrupted(ref)
            if reported is not None:
                # Ando's standard "I can't run right now" card: it says the
                # problem is on this agent's side and shows the person who
                # connected it how to fix it.
                arguments, message_id = reported
                self.state.prepare_reply(ref["event_id"], 0, "report_problem", arguments)
                self.state.sent(ref["event_id"], 0, message_id)
            else:
                tool, target = self._reply_target(ref)
                self.state.prepare_reply(
                    ref["event_id"], 0, tool, {**target, "markdown_content": INTERRUPTED_NOTICE}
                )
            logger.warning(
                "Ando message %s: the Hermes turn stopped before replying; telling the member to ask again",
                ref["message_id"],
            )
        seen_key = self._seen_key(ref)
        stored = self.state.replies(ref["event_id"])
        draft = self.state.get(self._held_key(ref))
        if draft:
            # Ando held this reply before a restart. Every part Hermes sent is
            # in the saved draft; the outbox has only the first.
            await self._answer_held(ref, json.loads(draft), check_back)
            self._finish(ref)
            return
        if stored or self.state.pending_uploads(ref["event_id"]):
            # A prior process prepared a response. Resume its exact write, never regenerate it.
            # Attachments frozen before a crash finish uploading under the same keys first.
            for ordinal, arguments in await files.resume_reply_files(
                self.transport,
                self.state,
                ref["event_id"],
                can_upload="upload_attachment" not in self.disabled_names,
            ):
                tool, target = self._resumed_target(ref)
                self.state.prepare_reply(
                    ref["event_id"], ordinal, tool, {**target, **arguments}
                )
            replies = self.state.replies(ref["event_id"])
            saved_seen = self.state.get(seen_key) or None
            confirmed_ids = {
                message_id for _, _, _, message_id in replies if message_id is not None
            }
            # Replay only trusts the watermark captured when the reply was generated.
            # Preserve a saved watermark from a non-reply post (status/approval) over
            # earlier confirmed parts, while advancing past every confirmed part when
            # no newer non-reply watermark was saved.
            preserve_saved = saved_seen is not None and saved_seen not in confirmed_ids
            self.last_posted = saved_seen
            held = None
            for ordinal, tool, arguments, message_id in replies:
                if tool in self.disabled_names:
                    raise SetupRequired(
                        "Ando replies are disabled in Settings > Members"
                    )
                if message_id is None:
                    try:
                        result = await self.transport.call(
                            tool, self._past_own_posts(tool, arguments)
                        )
                    except ToolError as exc:
                        if exc.reason == _THREAD_MOVED_ON:
                            if self._can_answer_again(ref, ordinal, arguments):
                                held = [
                                    part["markdown_content"]
                                    for _, _, part, _ in replies
                                    if part.get("markdown_content")
                                ]
                                break
                            receipt = await self._post_past_newer(ref, tool, arguments)
                            if receipt is None:
                                break
                            message_id = self._message_id(receipt)
                            self.state.sent(ref["event_id"], ordinal, message_id)
                            self._save_seen_through(ref, message_id)
                            preserve_saved = False
                            continue
                        if exc.code not in _TERMINAL_CODES:
                            raise
                        # The frozen reply can never post unchanged, and raising
                        # would replay it on every reconnect with the whole
                        # inbox stuck behind it. Retire it and the parts after it.
                        logger.warning(
                            "Ando refused the prepared reply for message %s (%s); retiring it so the inbox can move on",
                            ref["message_id"],
                            exc.reason or exc.code,
                        )
                        break
                    message_id = self._message_id(result)
                    self.state.sent(ref["event_id"], ordinal, message_id)
                    self._save_seen_through(ref, message_id)
                    preserve_saved = False
                elif not preserve_saved:
                    self.last_posted = message_id
            self.last_posted = None
            if held is not None:
                await self._answer_held(ref, held, check_back)
            self._finish(ref)
            return
        self.active = ref
        self.ordinal = 0
        self.status_messages = {}
        self.status_keys = {}
        self.last_posted = seen_through_message_id
        self.silent_completed = False
        self._save_seen_through(ref)
        self.state.begin(ref["event_id"])
        logger.info(
            "Ando starting a Hermes turn for message %s in %s",
            ref["message_id"],
            ref["conversation_id"],
        )
        try:
            await self.dispatch(ref, message, self.disabled_names)
            replies = self.state.replies(ref["event_id"])
            held = self.held_parts
            unconfirmed = held is None and any(not reply[3] for reply in replies)
            if unconfirmed or (not replies and not check_back and not self.silent_completed):
                raise RuntimeError("Hermes finished without a confirmed Ando reply")
            if held is not None:
                # Completed only afterwards: a restart in between answers again
                # from the saved draft.
                self._end_turn()
                await self._answer_held(ref, held, check_back)
            self._finish(ref)
            if held is not None:
                return
            if replies:
                logger.info("Ando replied to message %s", ref["message_id"])
            elif self.silent_completed:
                logger.info(
                    "Ando turn on message %s ended silently without posting",
                    ref["message_id"],
                )
            else:
                logger.info(
                    "Ando check-back on message %s ended with nothing to post",
                    ref["message_id"],
                )
        finally:
            self._end_turn()

    def _finish(self, ref):
        # Completed first: a stop in between must not replay the original reply.
        self.state.complete(ref["event_id"])
        for key in (self._seen_key(ref), self._held_key(ref)):
            if self.state.get(key):
                self.state.set(key, "")

    def _end_turn(self):
        self.active = None
        self.status_messages = {}
        self.status_keys = {}
        self.last_posted = None
        self.silent_completed = False
        self.held_parts = None

    @staticmethod
    def _can_answer_again(ref, ordinal, args):
        # One second answer per message. A reply already half posted, or one
        # carrying uploaded files, cannot be written again without repeating.
        return not ref.get("after_hold") and ordinal == 0 and not args.get("file_ids")

    async def _answer_held(self, ref, parts, check_back):
        """Show the agent what arrived in the thread and let it answer once more."""
        logger.info(
            "Ando held the reply to message %s because the thread moved on; answering again",
            ref["message_id"],
        )
        history, seen_through = await latest_thread_context(
            self.transport, self._thread_item(ref)
        )
        await self._handle(
            {**ref, "event_id": f"{ref['event_id']}:held", "after_hold": True},
            history,
            held_reply_preface("\n\n".join(parts)),
            check_back,
            seen_through,
        )

    async def _post_past_newer(self, ref, tool, args, *, save_seen=True):
        """Post a held reply anyway, confirming the newest thread message as seen.

        Only for a reply the agent cannot write again. Losing it is worse than
        landing under a message that arrived in the last few seconds.
        """
        for _ in range(_CONFIRM_ATTEMPTS):
            _, newest = await latest_thread_context(self.transport, self._thread_item(ref))
            if save_seen:
                self._save_seen_through(ref, newest)
                call_args = self._past_own_posts(tool, args)
            else:
                call_args = self._with_seen_through(
                    tool, args, newest if newest is not None else self.last_posted
                )
            try:
                return await self.transport.call(tool, call_args)
            except ToolError as exc:
                if exc.reason != _THREAD_MOVED_ON:
                    raise
        logger.warning(
            "Ando kept holding the reply to message %s; it was not posted",
            ref["message_id"],
        )
        return None

    @staticmethod
    def _thread_item(ref):
        # A reply to a top-level message sits in the thread under that message.
        return {
            "message_id": ref["message_id"],
            "conversation_id": ref["conversation_id"],
            "thread_root_message_id": ref["thread_id"] or ref["message_id"],
        }

    async def _report_interrupted(self, ref):
        """Report the stopped turn with report_problem, or None to post the notice.

        Ando posts the card once per conversation and kind for ten minutes,
        so a retry after a lost answer or a crash here finds the same card.
        Only a definite refusal (an Ando server without report_problem, or one
        that turns it down) falls back to the text notice; any other failure
        is raised, so the event is retried instead of posting both.
        """
        arguments = {
            "kind": "crashed",
            "summary": INTERRUPTED_NOTICE,
            "conversation_id": ref["conversation_id"],
        }
        if ref["thread_id"]:
            arguments["thread_root_id"] = ref["thread_id"]
        try:
            result = await self.transport.call("report_problem", arguments)
            return arguments, self._message_id(result)
        except TOOL_REFUSALS as exc:
            logger.info(
                "Ando report_problem unavailable (%s); posting the text notice",
                type(exc).__name__,
            )
            return None

    @staticmethod
    def _message_id(result):
        value = result.get("message_id")
        if not isinstance(value, str) or not value:
            raise RuntimeError("Ando did not confirm the sent message")
        return value

    @staticmethod
    def _sent_at(receipt):
        value = receipt.get("created_at")
        if isinstance(value, (int, float)):
            sent = datetime.fromtimestamp(value / 1000, timezone.utc)
            return sent.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        return value

    @staticmethod
    def _reply_target(ref):
        # Answer the message itself, in channels and DMs alike; Ando posts it in
        # that message's thread, starting one under a top-level message.
        # Naming the thread root instead tells Ando every reply after the root,
        # this message included, is one the agent missed, so the reply is held
        # and the frozen retry is held again on every pass.
        return "reply_to_message", {"message_id": ref["message_id"]}

    def _resumed_target(self, ref):
        # Files frozen before an upgrade finish where the turn's saved text
        # went, so one answer never splits between the chat and a thread.
        for _, tool, arguments, _ in self.state.replies(ref["event_id"]):
            if tool == "send_message" and "conversation_id" in arguments:
                return tool, {"conversation_id": arguments["conversation_id"]}
            if tool == "reply_to_message" and "message_id" in arguments:
                return tool, {"message_id": arguments["message_id"]}
        return self._reply_target(ref)

    def _reply_call(self, chat_id, content, *, attachments=False):
        ref = self.active
        if ref is None or chat_id != self.chat_id(ref):
            raise SetupRequired(
                "Ando sends must reply to the active authorized conversation"
            )
        if not attachments and (not isinstance(content, str) or not content.strip()):
            raise ValueError("An Ando reply must contain text")
        tool, args = self._reply_target(ref)
        if tool in self.disabled_names:
            raise SetupRequired("Ando replies are disabled in Settings > Members")
        if isinstance(content, str) and content.strip():
            args["markdown_content"] = content
        return ref, tool, args

    @staticmethod
    def _seen_key(ref):
        return f"seen_through:{ref['event_id']}"

    @staticmethod
    def _held_key(ref):
        return f"held:{ref['event_id']}"

    def _hold(self, ref, *parts):
        """Keep parts of a held reply for the second answer, across a restart too."""
        self.held_parts = [*(self.held_parts or []), *(part for part in parts if part)]
        self.state.set(self._held_key(ref), json.dumps(self.held_parts))

    def _save_seen_through(self, ref, message_id=None):
        if message_id is not None:
            self.last_posted = message_id
        if ref is not None and self.last_posted:
            self.state.set(self._seen_key(ref), self.last_posted)

    def mark_seen_through(self, message_id):
        """Persist a newer thread message consumed or posted during the active turn."""
        if message_id:
            self._save_seen_through(self.active, message_id)

    @staticmethod
    def _with_seen_through(tool, args, seen_through):
        if tool != "reply_to_message" or seen_through is None:
            return args
        return {**args, "seen_through_message_id": seen_through}

    def _past_own_posts(self, tool, args):
        # Ando holds a thread reply when anything was posted after the message
        # it answers, this turn's own status line or first part included, so
        # name the newest of them as seen. It stays out of the frozen
        # arguments: after a restart this turn may know a later post.
        return self._with_seen_through(tool, args, self.last_posted)

    def end_silently(self, chat_id):
        """Mark the active turn intentionally complete without posting to Ando."""
        ref = self.active
        if ref is None or chat_id != self.chat_id(ref):
            raise SetupRequired(
                "Ando sends must reply to the active authorized conversation"
            )
        self.silent_completed = True

    async def send(self, chat_id, content, *, thread_id=None):
        if self.active is None:
            # No turn is running, so this is not a reply: the agent starts a
            # post of its own, such as a scheduled Hermes job delivering to a
            # channel. During a turn, a send elsewhere is still refused, so a
            # turn's answer never lands in the wrong chat.
            return await self.post_proactive(chat_id, content, thread_id=thread_id)
        if is_silent_reply(content):
            self.end_silently(chat_id)
            return None
        ref, tool, args = self._reply_call(chat_id, content)
        if self.held_parts is not None:
            self._hold(ref, content)
            return None
        return await self._send_frozen(ref, tool, args)

    def conversation_for(self, chat_id):
        """The Ando conversation a Hermes chat ID names, or SetupRequired.

        Accepts this agent's namespaced chat ID or a bare conversation ID, so
        a home channel can be configured with either.
        """
        if not isinstance(chat_id, str) or not chat_id.strip():
            raise SetupRequired("An Ando post needs a conversation")
        parts = chat_id.strip().split("/")
        if len(parts) == 3:
            if parts[:2] != [self.workspace_id, self.membership_id]:
                raise SetupRequired("That chat belongs to another Ando agent")
            conversation_id = parts[2]
        elif len(parts) == 1:
            conversation_id = parts[0]
        else:
            raise SetupRequired("Malformed Ando chat ID")
        if not conversation_id:
            raise SetupRequired("An Ando post needs a conversation")
        conversation_id = conversation_uuid(conversation_id)
        if (
            self.allowed_conversations
            and conversation_id not in self.allowed_conversations
        ):
            raise SetupRequired(
                "That conversation is not in allowed_conversations"
            )
        return conversation_id

    async def post_proactive(self, chat_id, content, *, thread_id=None):
        if is_silent_reply(content):
            return None
        conversation_id = self.conversation_for(chat_id)
        # Hermes assumes a dispatched cron send succeeded after 60 seconds.
        # Never sit behind a model turn or another send while that clock runs.
        if self._posting_lock.locked():
            raise DeliveryBusy("Ando is busy sending a message; retry after it completes")
        async with self._posting_lock:
            if conversation_id == self._receiving_conversation:
                raise DeliveryBusy("Ando is busy answering this chat; retry after its turn finishes")
            return await self._post_proactive(chat_id, content, thread_id=thread_id)

    async def _post_proactive(self, chat_id, content, *, thread_id=None):
        """A new message the agent starts itself, outside any turn.

        Ando validates access and that a thread belongs to the named chat in
        the send_message write. This is an independent post, not an answer to
        an older message subject to the reply API's newer-message guard.
        Never goes into a turn's outbox, so a restart does not resend it.
        """
        if is_silent_reply(content):
            return None
        if not isinstance(content, str) or not content.strip():
            raise ValueError("An Ando post must contain text")
        conversation_id = self.conversation_for(chat_id)
        if thread_id is not None and (
            not isinstance(thread_id, str) or not thread_id.strip()
        ):
            raise ValueError("An Ando thread target must be a non-empty message ID")
        await self.preferences()
        if "send_message" in self.disabled_names:
            raise SetupRequired("Ando posting is disabled in Settings > Members")
        args = {"conversation_id": conversation_id, "markdown_content": content}
        if thread_id is not None:
            args["thread_root_message_id"] = thread_id.strip()
        result = await self.transport.call("send_message", args)
        message_id = self._message_id(result)
        logger.info("Ando proactive post %s in %s", message_id, conversation_id)
        return message_id

    async def send_files(self, chat_id, paths, caption=None):
        """One durable reply carrying local files: frozen, uploaded once, posted once.

        paths is [(path, filename or None)]. Raises files.AttachmentFailed before
        anything is posted, so Hermes can report the failure in its own words.
        """
        if "upload_attachment" in self.disabled_names:
            raise files.AttachmentFailed("Ando file uploads are disabled in Settings > Members")
        ref, tool, args = self._reply_call(chat_id, caption, attachments=True)
        if self.held_parts is not None:
            # Hermes attaches a file its answer names this way.
            self._hold(ref, caption, *(f"MEDIA:{path}" for path, _ in paths))
            return None
        local = files.local_files(paths)
        self._save_seen_through(ref)
        reply = await files.upload_reply_files(
            self.transport, self.state, ref["event_id"], self.ordinal, local, caption
        )
        args.pop("markdown_content", None)
        return await self._send_frozen(ref, tool, {**args, **reply})

    async def fetch_attachments(self, message):
        return await files.fetch_attachments(
            self.transport, message, can_read="get_file" not in self.disabled_names
        )

    async def _send_frozen(self, ref, tool, args):
        self._save_seen_through(ref)
        args, message_id = self.state.prepare_reply(
            ref["event_id"], self.ordinal, tool, args
        )
        if message_id is None:
            try:
                result = await self.transport.call(tool, self._past_own_posts(tool, args))
            except ToolError as exc:
                if exc.reason != _THREAD_MOVED_ON:
                    raise
                if self._can_answer_again(ref, self.ordinal, args):
                    # The turn finishes first; never invent a sent message ID.
                    self._hold(ref, args["markdown_content"])
                    return None
                receipt = await self._post_past_newer(ref, tool, args)
                if receipt is None:
                    raise
                message_id = self._message_id(receipt)
            else:
                message_id = self._message_id(result)
            self.state.sent(ref["event_id"], self.ordinal, message_id)
        self.ordinal += 1
        self._save_seen_through(ref, message_id)
        return message_id

    async def send_status(self, chat_id, content, key=None):
        """A mid-turn status line, such as Hermes's "still working" heartbeat.

        It goes where the reply goes but never into the outbox: it is not the
        turn's reply, and a restart does not resend it. With a key, a later
        status of the same kind edits the first instead of adding another.
        """
        if key is not None and key in self.status_keys:
            message_id = self.status_keys[key]
            with contextlib.suppress(Exception):
                await self.edit_status(chat_id, message_id, content)
                return message_id
            self.status_keys.pop(key, None)
        ref, tool, args = self._reply_call(chat_id, content)
        posted_past_newer = False
        try:
            receipt = await self.transport.call(tool, self._past_own_posts(tool, args))
        except ToolError as exc:
            if exc.reason != _THREAD_MOVED_ON:
                raise
            receipt = await self._post_past_newer(ref, tool, args, save_seen=False)
            if receipt is None:
                raise
            posted_past_newer = True
        message_id = self._message_id(receipt)
        self.status_messages[message_id] = self._sent_at(receipt)
        if not posted_past_newer:
            self._save_seen_through(ref, message_id)
        if key is not None:
            self.status_keys[key] = message_id
        return message_id

    def _own_status(self, chat_id, message_id):
        self._reply_call(chat_id, "status")
        if message_id not in self.status_messages:
            raise SetupRequired("Ando changes only this turn's own status messages")

    async def edit_status(self, chat_id, message_id, content):
        self._own_status(chat_id, message_id)
        if not isinstance(content, str) or not content.strip():
            raise ValueError("An Ando status must contain text")
        await self.transport.call(
            "edit_message", {"message_id": message_id, "markdown_content": content}
        )

    async def delete_status(self, chat_id, message_id):
        self._own_status(chat_id, message_id)
        await self.transport.call("delete_message", {"message_id": message_id})
        self.status_messages.pop(message_id, None)

    def chat_id(self, ref):
        # Hermes only namespaces Slack by scope_id, so namespace our chat ID explicitly.
        return f"{self.workspace_id}/{self.membership_id}/{ref['conversation_id']}"
