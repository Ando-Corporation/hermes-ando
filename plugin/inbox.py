"""Use Ando's existing inbox for startup recovery and event-driven work.

Realtime is a wake signal. The inbox remains the authority for which messages
need attention, and its optional execution claim prevents competing receivers.
One worker sweeps it; wakes that arrive during a sweep run one more sweep.
"""

import asyncio
import json
import logging

from .protocol import SetupRequired, mentions_member, message_reference
from .transport import ToolError

try:
    from mcp.shared.exceptions import McpError
except ImportError:  # pragma: no cover - the MCP SDK ships with Hermes
    McpError = ToolError

_TOOL_REFUSALS = (ToolError, McpError)

logger = logging.getLogger(__name__)

# Ando returns one of these per message item. `get_message` names the exact
# source message (one inbox item per message); `get_messages_by_time_range`
# names the history window of an older grouped item.
SUPPORTED_RECOVERY_TOOLS = {"get_message", "get_messages_by_time_range"}

# Items that can answer a running turn's approval prompt. Ando lists a
# top-level channel message that mentions no one as a "notice", so a member
# who types /approve in the channel instead of the prompt's thread still
# answers it. Other message-backed notices start turns in sweep; consumed
# approval replies are marked complete so they cannot start another turn.
APPROVAL_REPLY_TYPES = {"mention", "direct_message", "reply", "notice"}


def is_read_inbox_item(item):
    """Whether Ando already recorded this item's current revision as read."""
    return item.get("handling_state") == "read"


def is_reaction_notice(item, membership_id=None):
    """Whether an inbox notice item is a reaction-only notification."""
    if item.get("type") != "notice":
        return False
    if item.get("kind") == "reaction":
        return True
    event_id = item.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        return False
    if membership_id:
        return event_id.startswith(f"inbox_item:{membership_id}:reaction:")
    return event_id.startswith("inbox_item:") and ":reaction:" in event_id


# A Jam the agent read while its summary was processing now has one (or
# processing failed). Ando lists it at the message the agent was answering.
CALL_SUMMARY_READY = "call_summary_ready"


def call_summary_preface(item):
    call_id = item.get("call_id") or (item.get("recovery") or {}).get(
        "arguments", {}
    ).get("call_id")
    recovery = item.get("recovery") or {}
    args = recovery.get("arguments") or {"call_id": call_id}
    access_hint = f" Read get_call with {json.dumps(args)}; keep any forwarded_message_id when reading its transcript."
    if item.get("summary_status") == "failed":
        return (
            f"Ando: processing the Jam you read earlier (call_id {call_id}) failed, "
            "so its summary will not arrive. If its transcript has text, finish the "
            "request below from that; otherwise tell the asker in one line that the "
            "summary could not be produced." + access_hint
        )
    return (
        f"Ando: the Jam you read earlier (call_id {call_id}) has finished processing, "
        "and its summary is ready now. Read the Jam again and finish the request "
        "below, without saying you were waiting or woken." + access_hint
    )


# A check-back the agent booked (check_back) has come due. Ando lists it at the
# message the agent booked it from, with the reason the agent gave itself.
CHECK_BACK_DUE = "check_back_due"


def check_back_preface(item):
    reason = item.get("reason") or "follow up on this thread"
    return (
        f"Ando: the check-back you booked earlier is due now. Your reason: {reason} "
        "Look again and post only if there is something new or useful to say; "
        "do not mention being woken or the check-back itself."
    )


# A member pressed a button on a card the agent posted, on an action that asks
# to wake the agent (wakeAgent). Ando lists it at the card's message, with who
# pressed what and the press's input.
CARD_PRESS = "card_press"


def card_press_preface(item):
    reason = item.get("reason") or (
        f"A member pressed {json.dumps(item.get('action_id'))} on your card."
    )
    return (
        f"Ando: {reason} The card below is the one that was pressed; "
        "do not mention being woken."
    )


class InboxRecovery:
    def __init__(self, transport, delivery, approval=None):
        self.transport = transport
        self.delivery = delivery
        # approval(ref, message) returns an async answer for a reply that
        # resolves the running turn's pending approval, else None.
        self.approval = approval
        self.lock = asyncio.Lock()
        self.owner = transport.connection["receiver_id"]
        self.warned = set()
        self.wanted = asyncio.Event()
        self.approvals_task = None
        self.approvals_wanted = False
        # Set when Hermes posts an approval prompt: the turn it belongs to and
        # the replies already waiting then, which cannot be answers to it.
        self.armed = None
        # Cached workspace member principal types ("agent" / "user") by membership_id.
        self._member_principal_types = {}

    async def _author_principal_type(self, message):
        """Return 'agent' or 'user' for message's author, or None if unknown."""
        explicit = message.get("author_principal_type") or message.get("author_type")
        if explicit in {"agent", "user"}:
            return explicit
        if explicit == "human":
            return "user"
        author_id = message.get("authorWorkspaceMembershipId")
        if not isinstance(author_id, str) or not author_id:
            return None
        if author_id in self._member_principal_types:
            return self._member_principal_types[author_id]
        if "get_workspace_member" in self.delivery.disabled_names:
            return None
        try:
            result = await self.transport.call(
                "get_workspace_member", {"membership_id": author_id}
            )
        except _TOOL_REFUSALS as exc:
            logger.debug(
                "Ando get_workspace_member unavailable for %s (%s); admitting normally",
                author_id,
                type(exc).__name__,
            )
            return None
        member = result.get("data", result) if isinstance(result, dict) else {}
        principal_type = member.get("principal_type") if isinstance(member, dict) else None
        if principal_type in {"agent", "user"}:
            self._member_principal_types[author_id] = principal_type
            return principal_type
        return None

    async def _is_unmentioned_agent_reply(self, item, message, messages):
        """Whether a thread reply item only contains unmentioned agent message(s)."""
        if item.get("type") != "reply":
            return False
        if mentions_member(message.get("content"), self.delivery.membership_id):
            return False
        if await self._author_principal_type(message) != "agent":
            return False
        recovery = item.get("recovery") or {}
        if recovery.get("tool") == "get_messages_by_time_range" and messages:
            root_id = item.get("thread_root_message_id")
            for prior in messages:
                if prior.get("id") == root_id:
                    continue
                if prior.get("authorWorkspaceMembershipId") == self.delivery.membership_id:
                    continue
                if mentions_member(prior.get("content"), self.delivery.membership_id):
                    return False
                if await self._author_principal_type(prior) != "agent":
                    return False
        return True

    def wake(self):
        self.wanted.set()
        if self.armed is None or not self.lock.locked() or not self.delivery.active:
            return
        # The worker is inside a turn blocked waiting for the member to approve
        # a command. Their reply cannot wait for that turn, so look beside it.
        self.approvals_wanted = True
        if self.approvals_task is None or self.approvals_task.done():
            self.approvals_task = asyncio.create_task(self.answer_approvals())

    async def pending_replies(self, conversation_id):
        """Message items waiting in one conversation, across every inbox page."""
        args = {"limit": 100}
        seen = set()
        items = []
        while True:
            result = await self.transport.call("get_agent_inbox", args)
            items += [
                item
                for item in result["items"]
                if item.get("type") in APPROVAL_REPLY_TYPES
                and not is_read_inbox_item(item)
                and not is_reaction_notice(item, self.delivery.membership_id)
                and item.get("message_id")
                and item.get("revision")
                and item.get("conversation_id") == conversation_id
            ]
            page = result["page"]
            cursor = page.get("next_cursor")
            if not page["has_more"] or not cursor or cursor in seen:
                return items
            seen.add(cursor)
            args = {**args, "cursor": cursor}

    async def arm_approvals(self, post):
        """Post Hermes's approval prompt so only replies sent after it can answer.

        The replies already waiting are read before the prompt is posted, so a
        member's quick answer can never land among them.
        """
        active = self.delivery.active
        if self.approval is None or active is None:
            return await post()
        self.armed = None
        try:
            waiting = await self.pending_replies(active["conversation_id"])
        except Exception as exc:  # noqa: BLE001 - unarmed, replies wait for the turn
            logger.warning(
                "Ando could not prepare approval replies (%s); they wait for the turn",
                type(exc).__name__,
            )
            return await post()
        posted = await post()
        self.armed = (active["event_id"], {item["message_id"] for item in waiting})
        # A reply can arrive before the prompt is armed; look once now.
        self.wake()
        return posted

    async def answer_approvals(self):
        try:
            while self.approvals_wanted:
                self.approvals_wanted = False
                active = self.delivery.active
                armed = self.armed
                if active is None or armed is None or armed[0] != active["event_id"]:
                    return
                earlier = armed[1] | {active["message_id"]}
                for item in await self.pending_replies(active["conversation_id"]):
                    if item["message_id"] in earlier:
                        continue
                    # One reply answers one prompt. A later prompt arms anew
                    # and wakes this loop, so scan again for replies to it.
                    if self.armed is not armed or await self.answer_approval(item, armed):
                        break
        except Exception as exc:  # noqa: BLE001 - the worker's next sweep still owns the item
            logger.warning(
                "Ando approval reply check failed (%s); the next sweep handles it",
                type(exc).__name__,
            )

    async def answer_approval(self, item, armed):
        """Answer the armed prompt with this reply; True once it is consumed."""
        key = f"message:{item['message_id']}"
        if self.delivery.state.completed(key):
            return False
        response = await self.transport.call(
            "get_message", {"message_id": item["message_id"]}
        )
        message = response.get("data", response)
        if message.get("id") != item["message_id"] or message.get(
            "conversation_id"
        ) != item["conversation_id"]:
            return False
        ref = {
            "message_id": item["message_id"],
            "conversation_id": item["conversation_id"],
            "author_id": message.get("authorWorkspaceMembershipId"),
        }
        answer = await self.approval(ref, message) if self.armed is armed else None
        if answer is None:
            return False
        revision = await self.acknowledge(item, "in_progress", item["revision"])
        if revision is None:
            return False
        # One reply answers one prompt. Disarm first: once answered, Hermes can
        # post its next prompt, which arms again, before answer() returns.
        self.armed = None
        active = self.delivery.active
        if (
            active is not None
            and active["thread_id"]
            and message.get("thread_root_id") == active["thread_id"]
        ):
            self.delivery.mark_seen_through(item["message_id"])
        await answer()
        self.delivery.state.complete(key)
        await self.acknowledge(item, "handled", revision)
        logger.info(
            "Ando message %s answered the running turn's approval", item["message_id"]
        )
        return True

    async def on_event(self, frame):
        message_reference(
            frame, self.delivery.workspace_id, self.delivery.membership_id
        )
        # Return at once so the socket acknowledges the wake. Ando closes a
        # socket whose event goes unacknowledged for 60 seconds, so waiting for
        # the Hermes turn dropped the connection on every longer turn.
        self.wake()

    async def run(self):
        while True:
            await self.wanted.wait()
            self.wanted.clear()
            await self.sweep()

    async def sweep(self):
        async with self.lock:
            found = 0
            # The default scope walks direct work, then thread updates, in one
            # stream, so an empty inbox costs one call rather than one per scope.
            args = {"limit": 100}
            seen = set()
            while True:
                result = await self.transport.call("get_agent_inbox", args)
                for item in result["items"]:
                    if is_read_inbox_item(item):
                        continue
                    if is_reaction_notice(item, self.delivery.membership_id):
                        await self.retire_reaction_notice(item)
                        continue
                    if item.get("type") in {
                        "mention",
                        "direct_message",
                        "reply",
                        "notice",
                    } and item.get("message_id"):
                        found += 1
                        await self.handle(item)
                    elif item.get("type") == CALL_SUMMARY_READY:
                        found += 1
                        await self.handle_call_summary(item)
                    elif item.get("type") == CHECK_BACK_DUE:
                        found += 1
                        await self.handle_check_back(item)
                    elif item.get("type") == CARD_PRESS:
                        found += 1
                        await self.handle_card_press(item)
                page = result["page"]
                if not page["has_more"]:
                    break
                cursor = page.get("next_cursor")
                if not cursor or cursor in seen:
                    raise SetupRequired("Ando inbox pagination did not advance")
                seen.add(cursor)
                args = {**args, "cursor": cursor}
            if found:
                logger.info("Ando inbox sweep processed %d message item(s)", found)
            else:
                logger.debug("Ando inbox sweep found no message items")

    async def acknowledge(self, item, state, revision):
        result = await self.transport.call(
            "acknowledge_agent_inbox_item",
            {
                "event_id": item["event_id"],
                "expected_revision": revision,
                "state": state,
                "execution_id": self.owner,
            },
        )
        if result["status"] in {"stale_revision", "not_found"}:
            return None
        if result["status"] == "execution_conflict":
            raise SetupRequired(
                "Another receiver owns unfinished Ando work. Stop competing polling or receivers and recover the original profile; never rerun unknown tool effects"
            )
        if (
            result["status"] not in {"acknowledged", "already_acknowledged"}
            or result.get("execution_id") != self.owner
        ):
            raise SetupRequired(
                "Ando has not enabled durable receiver claims; update the backend before using this plugin"
            )
        return result.get("current_revision")

    async def history(self, item):
        recovery = item.get("recovery")
        if not recovery or recovery.get("tool") != "get_messages_by_time_range":
            # Reaction-only recovery is not a request for a generated message.
            return None
        args = dict(recovery["arguments"])
        messages = {}
        seen = set()
        while True:
            result = await self.transport.call("get_messages_by_time_range", args)
            coverage = result.get("coverage", {})
            if coverage.get("omitted_count", 0):
                raise SetupRequired(
                    "Ando history is incomplete; recover the item with full context before replying"
                )
            for message in result["items"]:
                if message.get("conversation_id") != item["conversation_id"]:
                    raise SetupRequired(
                        "Ando history returned a different conversation"
                    )
                if message.get("thread_root_message_id") == item.get(
                    "thread_root_message_id"
                ):
                    if message.get("content_truncated"):
                        full = await self.transport.call(
                            "get_message", {"message_id": message["id"]}
                        )
                        full = full.get("data", full)
                        if (
                            full.get("id") != message["id"]
                            or full.get("conversation_id") != item["conversation_id"]
                            or full.get("content_truncated")
                        ):
                            raise SetupRequired(
                                "Ando could not recover the complete original message"
                            )
                        message = {**message, **full}
                    messages[message["id"]] = message
            if len(json.dumps(list(messages.values()))) > 120000:
                raise SetupRequired(
                    "Ando recovery context exceeds the supported turn size; review this item before continuing"
                )
            page = result["page"]
            if not page["has_more"]:
                root_id = item.get("thread_root_message_id")
                if root_id and root_id not in messages:
                    root = await self.transport.call(
                        "get_message", {"message_id": root_id}
                    )
                    root = root.get("data", root)
                    if (
                        root.get("id") != root_id
                        or root.get("conversation_id") != item["conversation_id"]
                        or root.get("content_truncated")
                    ):
                        raise SetupRequired(
                            "Ando could not recover the original thread root"
                        )
                    return [root, *messages.values()]
                return list(messages.values())
            cursor = page.get("next_cursor")
            if not cursor or cursor in seen:
                raise SetupRequired("Ando history pagination did not advance")
            seen.add(cursor)
            period = result.get("period_digest", {})
            args = {**args, "cursor": cursor}
            for bound in ("start_at", "end_at"):
                if bound in period:
                    args[bound] = period[bound]

    async def thread_root(self, item):
        """Context for a single-message item: its thread root, when it is a reply."""
        root_id = item.get("thread_root_message_id")
        if not root_id or root_id == item["message_id"]:
            return []
        root = await self.transport.call("get_message", {"message_id": root_id})
        root = root.get("data", root)
        if (
            root.get("id") != root_id
            or root.get("conversation_id") != item["conversation_id"]
            or root.get("content_truncated")
        ):
            raise SetupRequired("Ando could not recover the original thread root")
        return [root]

    async def rewake_thread_context(self, item):
        """Latest thread context and seen_through watermark for a threaded rewake."""
        root_id = item.get("thread_root_message_id")
        if not root_id:
            return None, None
        try:
            result = await self.transport.call(
                "get_thread_replies",
                {"message_id": root_id, "latest": True, "limit": 20},
            )
        except _TOOL_REFUSALS:
            return await self.thread_root(item) or None, None
        data = result.get("data") if isinstance(result.get("data"), dict) else result
        raw_items = data.get("items") if isinstance(data, dict) else None
        replies = [
            entry
            for entry in (raw_items if isinstance(raw_items, list) else [])
            if isinstance(entry, dict)
            and isinstance(entry.get("id"), str)
            and entry["id"]
            and (
                not entry.get("conversation_id")
                or entry.get("conversation_id") == item["conversation_id"]
            )
        ]
        seen_through = None
        if replies and replies[-1]["id"] != item["message_id"]:
            seen_through = replies[-1]["id"]
        history = []
        root = result.get("thread_root") if isinstance(result, dict) else None
        if (
            isinstance(root, dict)
            and root.get("id") == root_id
            and (
                not root.get("conversation_id")
                or root.get("conversation_id") == item["conversation_id"]
            )
        ):
            if root_id != item["message_id"]:
                history.append(root)
        elif root_id != item["message_id"]:
            history.extend(await self.thread_root(item))
        history.extend(
            reply for reply in replies if reply["id"] != item["message_id"]
        )
        return history or None, seen_through

    async def handle_call_summary(self, item):
        """Answer the asking message again once its Jam summary is ready."""
        await self.handle_rewake(item, "call-summary", call_summary_preface(item))

    async def handle_check_back(self, item):
        """Come back to the booked-from message when its check-back is due."""
        await self.handle_rewake(
            item, "check-back", check_back_preface(item), check_back=True
        )

    async def retire_reaction_notice(self, item):
        """Retire a reaction-only notice as read without starting a turn."""
        if not item.get("revision") or not item.get("event_id"):
            return
        revision = await self.acknowledge(item, "in_progress", item["revision"])
        if revision is not None:
            await self.acknowledge(item, "read", revision)
            logger.info(
                "Ando reaction notice %s retired as read without starting a turn",
                item["event_id"],
            )

    async def handle_card_press(self, item):
        """Act on a press of one of the agent's own cards. The card is the
        agent's message, so it runs like a check-back (its own message, may
        end quietly), but the local allowlist applies to whoever pressed."""
        if is_read_inbox_item(item):
            return
        allowed = self.delivery.allowed_users
        presser = item.get("pressed_by_member_id")
        if allowed is not None and "*" not in allowed and presser not in allowed:
            if not item.get("revision"):
                raise SetupRequired(
                    "Ando must return revisioned inbox items before automatic receiving can start"
                )
            logger.warning(
                "Ando card press %s is from member %s, who is not in allowed_users; no turn. "
                "Set ANDO_ALLOWED_USERS or ANDO_ALLOW_ALL_USERS to admit them",
                item["event_id"],
                presser,
            )
            revision = await self.acknowledge(item, "in_progress", item["revision"])
            if revision is not None:
                await self.acknowledge(item, "read", revision)
            return
        await self.handle_rewake(
            item, "card-press", card_press_preface(item), check_back=True
        )

    async def handle_rewake(self, item, kind, preface, check_back=False):
        """Run one more turn on an earlier message, named by a virtual inbox item."""
        if is_read_inbox_item(item):
            return
        if not item.get("revision"):
            raise SetupRequired(
                "Ando must return revisioned inbox items before automatic receiving can start"
            )
        revision = await self.acknowledge(item, "in_progress", item["revision"])
        if revision is None:
            return
        message_id = item.get("message_id")
        if not message_id or item.get("recovery") is None:
            # No message to answer (a Jam read outside a request, or access
            # to the thread was removed).
            logger.info(
                "Ando %s item %s has no message to answer; marking it read",
                kind,
                item["event_id"],
            )
            await self.acknowledge(item, "read", revision)
            return
        try:
            response = await self.transport.call("get_message", {"message_id": message_id})
        except ToolError:
            # The transport cannot distinguish a refusal from a temporary
            # backend error. Leave the item claimed for this receiver to retry;
            # the next listing retires it only if canonical access was revoked.
            logger.warning("Ando %s source unavailable; leaving item for retry", kind)
            return
        message = response.get("data", response)
        if (
            message.get("id") != message_id
            or message.get("conversation_id") != item["conversation_id"]
        ):
            raise SetupRequired("Ando returned a different source message")
        item = {
            **item,
            "thread_root_message_id": message.get("thread_root_id")
            or item.get("thread_root_message_id"),
        }
        frame = {
            "payload": {
                "id": f"{kind}:{item['event_id']}",
                "type": "message.created",
                "workspace_id": self.delivery.workspace_id,
                "data": {
                    "object": {
                        "id": message_id,
                        "conversation_id": item["conversation_id"],
                        "authorWorkspaceMembershipId": message.get(
                            "authorWorkspaceMembershipId"
                        ),
                    }
                },
                "related": {
                    "thread_root_message_id": item.get("thread_root_message_id")
                },
            }
        }
        history, seen_through = await self.rewake_thread_context(item)
        await self.delivery.handle(
            frame,
            history=history,
            event_key=f"{kind}:{item['event_id']}",
            preface=preface,
            seen_through_message_id=seen_through,
            **({"check_back": True} if check_back else {}),
        )
        await self.acknowledge(item, "handled", revision)
        logger.info("Ando %s item %s handled", kind, item["event_id"])

    async def handle(self, item):
        if is_read_inbox_item(item):
            return
        if is_reaction_notice(item, self.delivery.membership_id):
            await self.retire_reaction_notice(item)
            return
        if not item.get("revision"):
            raise SetupRequired(
                "Ando must return revisioned inbox items before automatic receiving can start"
            )
        recovery = item.get("recovery")
        tool = recovery.get("tool") if recovery else None
        if recovery and tool not in SUPPORTED_RECOVERY_TOOLS:
            # Leave the item unclaimed and unread so a plugin that understands
            # this recovery shape can still answer it. Never drop it silently.
            if item["event_id"] not in self.warned:
                self.warned.add(item["event_id"])
                logger.warning(
                    "Ando inbox item %s (%s) has recovery tool %r; this plugin supports %s. "
                    "Leaving it unread; upgrade the Ando Hermes plugin to answer it",
                    item["event_id"],
                    item.get("type"),
                    tool,
                    sorted(SUPPORTED_RECOVERY_TOOLS),
                )
            return
        logger.info(
            "Ando inbox item %s (%s, message %s, recovery %s, state %s)",
            item["event_id"],
            item.get("type"),
            item.get("message_id"),
            tool,
            item.get("handling_state"),
        )
        state = self.delivery.state
        # Acquire before any generation; the claim survives disconnects and new
        # messages. The same installation may resume its prepared reply.
        revision = await self.acknowledge(item, "in_progress", item["revision"])
        if revision is None:
            return
        current_item = item
        pending_key = f"pending:{item['event_id']}"
        pending = state.get(pending_key)
        if pending:
            item = json.loads(pending)
        else:
            state.set(pending_key, json.dumps(item))
        key = f"message:{item['message_id']}"
        disabled = await self.delivery.preferences()
        if {"get_message", "list_conversations"} & disabled:
            raise SetupRequired("Ando message reading is disabled in Settings > Members")
        recovery = item.get("recovery")
        if not current_item.get("recovery") or not recovery:
            # Revoked/inaccessible activity has no recoverable context.
            # Retire that row without trying to read its unavailable source.
            logger.info(
                "Ando inbox item %s has no recoverable context (access removed); marking it read",
                current_item["event_id"],
            )
            await self.acknowledge(current_item, "read", revision)
            state.set(pending_key, "")
            return
        response = await self.transport.call(
            "get_message", {"message_id": item["message_id"]}
        )
        message = response.get("data", response)
        if (
            message.get("id") != item["message_id"]
            or message.get("conversation_id") != item["conversation_id"]
        ):
            raise SetupRequired("Ando returned a different source message")
        # Mention inbox rows group activity across a conversation. Their thread
        # field can be empty even when the latest source message is a reply.
        # The source message owns the reply destination and history boundary.
        item = {
            **item,
            "thread_root_message_id": message.get(
                "thread_root_id", item.get("thread_root_message_id")
            ),
        }
        if recovery["tool"] == "get_message":
            # One item per message: the source message is the request. Earlier
            # unhandled messages are their own items and get their own turns.
            messages = await self.thread_root(item)
            covered_now = [item["message_id"]]
        else:
            messages = await self.history(item)
            if messages is None:
                await self.acknowledge(current_item, "read", revision)
                state.set(pending_key, "")
                return
            covered_now = [
                m["id"]
                for m in messages
                if m.get("authorWorkspaceMembershipId") != self.delivery.membership_id
            ]
        covered_key = f"covered:{key}"
        frozen = state.get(covered_key)
        if frozen is None:
            covered = covered_now
            state.set(covered_key, json.dumps(covered))
        else:
            covered = json.loads(frozen)
        if not state.started(key) and await self._is_unmentioned_agent_reply(
            item, message, messages
        ):
            logger.info(
                "Ando thread reply %s is from agent %s without mentioning this agent; skipping turn",
                item["message_id"],
                message.get("authorWorkspaceMembershipId"),
            )
            for message_id in covered:
                state.complete(f"message:{message_id}")
            state.set(pending_key, "")
            if item["message_id"] == current_item["message_id"]:
                await self.acknowledge(current_item, "handled", revision)
                logger.info("Ando inbox item %s handled", current_item["event_id"])
            else:
                self.wanted.set()
            return
        frame = {
            "payload": {
                "id": key,
                "type": "message.created",
                "workspace_id": self.delivery.workspace_id,
                "data": {
                    "object": {
                        "id": item["message_id"],
                        "conversation_id": item["conversation_id"],
                        "authorWorkspaceMembershipId": message.get(
                            "authorWorkspaceMembershipId"
                        ),
                    }
                },
                "related": {
                    "thread_root_message_id": item.get("thread_root_message_id")
                },
            }
        }
        seen_through = None
        if recovery["tool"] == "get_messages_by_time_range" and messages:
            if all(m.get("created_at") is not None for m in messages):
                newest = max(
                    messages,
                    key=lambda m: (str(m.get("created_at")), str(m.get("id") or "")),
                )
            else:
                newest = messages[-1]
            newest_id = newest.get("id")
            if (
                isinstance(newest_id, str)
                and newest_id
                and newest_id not in {item["message_id"], item.get("thread_root_message_id")}
            ):
                seen_through = newest_id
        await self.delivery.handle(
            frame,
            history=messages or None,
            seen_through_message_id=seen_through,
        )
        for message_id in covered:
            state.complete(f"message:{message_id}")
        state.set(pending_key, "")
        if item["message_id"] == current_item["message_id"]:
            await self.acknowledge(current_item, "handled", revision)
            logger.info("Ando inbox item %s handled", current_item["event_id"])
        else:
            # New source activity must be processed in its own turn. Retain the
            # durable claim; the next sweep sees it with a fresh revision.
            self.wanted.set()
