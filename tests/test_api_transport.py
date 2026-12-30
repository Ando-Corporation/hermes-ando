import asyncio
import contextlib
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

from hermes_test_support import load_hermes_source

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from test_invitation import VALUE


@unittest.skipUnless(
    os.environ.get("HERMES_SOURCE"), "Set HERMES_SOURCE for real MCP transport tests"
)
class ApiTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_invite_key_uses_mcp_bearer_and_public_api_ticket_without_oauth(self):
        load_hermes_source()
        import httpx2 as httpx
        from plugin.transport import AndoTransport

        seen = []

        async def handle(request):
            seen.append(str(request.url))
            self.assertEqual(
                request.headers["authorization"], "Bearer test-private-key"
            )
            if request.url.host == "api.ando.so":
                self.assertEqual(request.url.path, "/v1/realtime/connections")
                self.assertEqual(request.headers["x-api-key"], "test-private-key")
                body = json.loads(request.content)
                self.assertEqual(body["subscriptions"][0]["target"], "self")
                return httpx.Response(
                    200,
                    json={
                        "url": "wss://realtime.ando.so/link?ticket=private",
                        "protocol": "ando.realtime.v1",
                        "resume_cursor": "floor",
                        "subscriptions": [
                            {
                                "target": {
                                    "id": VALUE["agent_membership_id"],
                                    "type": "workspace_membership",
                                }
                            }
                        ],
                    },
                )
            self.assertEqual(str(request.url), VALUE["mcp_url"])
            if request.method in {"GET", "DELETE"}:
                return httpx.Response(405)
            body = json.loads(request.content)
            if "id" not in body:
                return httpx.Response(202)
            if body["method"] == "initialize":
                result = {
                    "protocolVersion": body["params"]["protocolVersion"],
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "Ando", "version": "1"},
                }
            elif body["method"] == "tools/list":
                result = {"tools": []}
            else:
                result = {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(
                                {"identity": {"identity_type": "agent"}}
                            ),
                        }
                    ]
                }
            return httpx.Response(
                200, json={"jsonrpc": "2.0", "id": body["id"], "result": result}
            )

        real = httpx.AsyncClient
        with (
            patch.dict(sys.modules, {
                "tools.mcp_tool": None,
                "tools.mcp_oauth": None,
                "tools.mcp_oauth_manager": None,
            }),
            patch.object(
                httpx,
                "AsyncClient",
                side_effect=lambda **kw: real(**kw, transport=httpx.MockTransport(handle)),
            ),
        ):
            transport = AndoTransport(
                None, VALUE["agent_membership_id"], connection=VALUE
            )
            async with transport.connected():
                result = await transport.call("get_current_identity", {})
                self.assertEqual(result["identity"]["identity_type"], "agent")
                await transport.ticket(None)
        self.assertTrue(any("/v1/realtime/connections" in url for url in seen))
        self.assertFalse(any("oauth" in url for url in seen))


class ToolErrorTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_tool_error_keeps_ando_error_code_and_reason_not_its_text(self):
        from types import SimpleNamespace

        from plugin.transport import AndoTransport, ToolError, workspace_not_open

        envelope = {
            "error": "Nothing was posted. Private thread context.",
            "code": "conflict",
            "reason": "newer_thread_messages",
        }
        result = SimpleNamespace(
            isError=True,
            content=[SimpleNamespace(type="text", text=json.dumps(envelope))],
        )

        class Session:
            async def call_tool(self, name, arguments):
                return result

        transport = AndoTransport.__new__(AndoTransport)
        transport.session = Session()
        with self.assertRaises(ToolError) as caught:
            await transport.call("reply_to_message", {})
        self.assertEqual(
            (caught.exception.code, caught.exception.reason),
            ("conflict", "newer_thread_messages"),
        )
        self.assertNotIn("Private", str(caught.exception))
        self.assertFalse(workspace_not_open(caught.exception))

        # The shape Ando returns while an agent's workspace is being set up.
        envelope.pop("reason")
        envelope.update(code="forbidden", error_code="team_setup_required")
        result.content[0].text = json.dumps(envelope)
        with self.assertRaises(ToolError) as caught:
            await transport.call("get_workspace_info", {})
        self.assertTrue(workspace_not_open(caught.exception))
        self.assertTrue(
            workspace_not_open(ExceptionGroup("closed", [caught.exception]))
        )


class ReplayRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_expired_replay_subscribes_before_inbox_recovery(self):
        from plugin.transport import ReplayExpired, listen
        from unittest.mock import AsyncMock, MagicMock
        calls = []
        async def ticket(cursor):
            calls.append(cursor)
            if cursor:
                raise ReplayExpired("expired")
            return {"url": "wss://example.invalid", "resume_cursor": "fresh"}
        transport = MagicMock(connection={"credential_mode": "invitation"})
        transport.ticket = ticket
        state = MagicMock()
        state.get.return_value = "old"
        socket = MagicMock(subprotocol="ando.realtime.v1")
        socket.__aiter__.return_value = iter([])
        context = MagicMock()
        context.__aenter__ = AsyncMock(return_value=socket)
        context.__aexit__ = AsyncMock(return_value=False)
        order = []
        with patch("plugin.transport.websocket_connect", return_value=context):
            await listen(transport, state, AsyncMock(), lambda: order.append("connected"),
                         lambda: order.append("wake"))
        self.assertEqual(calls, ["old", None])
        self.assertEqual(order, ["connected", "wake"])
        self.assertEqual(
            [call.args for call in state.set.call_args_list],
            [("cursor", None), ("cursor", "fresh")],
        )

    async def test_no_inbox_or_no_invitation_does_not_skip_expired_replay(self):
        from plugin.transport import ReplayExpired, listen
        from unittest.mock import AsyncMock, MagicMock
        for connection, recover in [({}, None), (None, AsyncMock())]:
            transport = MagicMock(connection=connection)
            transport.ticket = AsyncMock(side_effect=ReplayExpired("expired"))
            state = MagicMock()
            with self.assertRaises(ReplayExpired):
                await listen(transport, state, AsyncMock(), lambda: None, recover)
            self.assertEqual(transport.ticket.await_count, 1)
            state.set.assert_not_called()

    async def test_authorization_failure_never_retries_without_cursor(self):
        from plugin.transport import listen
        from plugin.protocol import SetupRequired
        from unittest.mock import AsyncMock, MagicMock
        transport = MagicMock(connection={})
        transport.ticket = AsyncMock(side_effect=SetupRequired("revoked"))
        state = MagicMock()
        with self.assertRaises(SetupRequired):
            await listen(transport, state, AsyncMock(), lambda: None, AsyncMock())
        self.assertEqual(transport.ticket.await_count, 1)
        state.set.assert_not_called()

    async def test_only_explicit_server_replay_expiry_is_classified(self):
        from plugin.transport import AndoTransport, ReplayExpired
        from plugin.protocol import SetupRequired
        from unittest.mock import AsyncMock, MagicMock
        transport = AndoTransport(None, VALUE["agent_membership_id"], connection=VALUE)
        response = MagicMock(status_code=400)
        response.json.return_value = {"error": {"code": "invalid_request", "message":
            "Realtime resume cursor is outside the 24-hour replay window. Reconnect without resume_from."}}
        transport.http = MagicMock(post=AsyncMock(return_value=response))
        with self.assertRaises(ReplayExpired):
            await transport.ticket("old")
        for status, message in [(401, "revoked"), (400, "invalid subscription")]:
            response.status_code = status
            response.json.return_value = {"error": {"code": "invalid_request", "message": message}}
            with self.assertRaises(SetupRequired) as result:
                await transport.ticket("old")
            self.assertNotIsInstance(result.exception, ReplayExpired)

    async def test_wake_policy_change_rejection_is_classified_only_for_a_resume(self):
        from plugin.transport import (
            AndoTransport, RealtimeRejected, ReplayExpired, ReplayPolicyChanged,
        )
        from plugin.protocol import SetupRequired
        from unittest.mock import AsyncMock, MagicMock
        transport = AndoTransport(None, VALUE["agent_membership_id"], connection=VALUE)
        for body in [
            {"error": {"code": "wake_policy_changed", "message": "Reconnect without resume_from."}},
            {"error_code": "wake_policy_changed"},
        ]:
            response = MagicMock(status_code=400)
            response.json.return_value = body
            transport.http = MagicMock(post=AsyncMock(return_value=response))
            with self.assertRaises(ReplayPolicyChanged) as result:
                await transport.ticket("old")
            self.assertNotIsInstance(result.exception, ReplayExpired)
            # Without a cursor the same code is not a replay problem, and not a
            # credential failure either: the receiver retries it with backoff.
            with self.assertRaises(RealtimeRejected) as result:
                await transport.ticket(None)
            self.assertNotIsInstance(result.exception, SetupRequired)

    async def test_wake_policy_change_drops_the_cursor_and_reconnects_once_from_now(self):
        from plugin.transport import ReplayPolicyChanged, listen
        from unittest.mock import AsyncMock, MagicMock
        # Inbox receivers sweep after subscribing; legacy receivers still reconnect.
        for connection, wake in [({"credential_mode": "invitation"}, True), (None, False)]:
            calls, order = [], []
            async def ticket(cursor):
                calls.append(cursor)
                if cursor:
                    raise ReplayPolicyChanged("changed")
                order.append("ticket")
                return {"url": "wss://example.invalid", "resume_cursor": "fresh"}
            transport = MagicMock(connection=connection)
            transport.ticket = ticket
            state = MagicMock()
            state.get.return_value = "old"
            socket = MagicMock(subprotocol="ando.realtime.v1")
            socket.__aiter__.return_value = iter([])
            context = MagicMock()
            context.__aenter__ = AsyncMock(return_value=socket)
            context.__aexit__ = AsyncMock(return_value=False)
            with patch("plugin.transport.websocket_connect", return_value=context):
                await listen(transport, state, AsyncMock(), lambda: order.append("connected"),
                             (lambda: order.append("wake")) if wake else None)
            self.assertEqual(calls, ["old", None])
            self.assertEqual(
                [call.args for call in state.set.call_args_list],
                [("cursor", None), ("cursor", "fresh")],
            )
            self.assertEqual(
                order, ["ticket", "connected", "wake"] if wake else ["ticket", "connected"]
            )

    async def test_wake_policy_change_retries_without_a_cursor_only_once(self):
        from plugin.transport import ReplayPolicyChanged, listen
        from plugin.protocol import SetupRequired
        from unittest.mock import AsyncMock, MagicMock
        transport = MagicMock(connection={})
        transport.ticket = AsyncMock(
            side_effect=[ReplayPolicyChanged("changed"), SetupRequired("revoked")]
        )
        state = MagicMock()
        state.get.return_value = "old"
        with self.assertRaises(SetupRequired) as result:
            await listen(transport, state, AsyncMock(), lambda: None, AsyncMock())
        self.assertNotIsInstance(result.exception, ReplayPolicyChanged)
        self.assertEqual(
            [call.args for call in transport.ticket.await_args_list], [("old",), (None,)]
        )

    async def test_a_reconnectable_disconnect_returns_its_retry_delay(self):
        from plugin.transport import receive_socket
        from unittest.mock import AsyncMock, MagicMock
        sent = []
        socket = FakeSocket(
            [{"type": "disconnect", "reason": "temporary_unavailable", "retry_after_seconds": 1}],
            sent,
        )
        state = MagicMock()
        self.assertEqual(await receive_socket(socket, state, AsyncMock()), 1)
        state.set.assert_not_called()

    async def test_malformed_replay_error_keeps_explicit_stop(self):
        from plugin.transport import AndoTransport, ReplayExpired
        from plugin.protocol import SetupRequired
        from unittest.mock import AsyncMock, MagicMock
        transport = AndoTransport(None, VALUE["agent_membership_id"], connection=VALUE)
        for body in [None, [], {"error": None}, {"error": {"message": None}}, ValueError("non-JSON")]:
            response = MagicMock(status_code=400)
            if isinstance(body, Exception):
                response.json.side_effect = body
            else:
                response.json.return_value = body
            transport.http = MagicMock(post=AsyncMock(return_value=response))
            with self.assertRaises(SetupRequired) as result:
                await transport.ticket("old")
            self.assertNotIsInstance(result.exception, ReplayExpired)


class FakeSocket:
    """Yields scripted frames, then drops like a server-closed socket."""

    subprotocol = "ando.realtime.v1"

    def __init__(self, frames, sent):
        self.frames = list(frames)
        self.sent = sent
        self.drop = asyncio.Event()

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.frames:
            return json.dumps(self.frames.pop(0))
        await self.drop.wait()
        raise ConnectionError("server closed the socket")

    async def send(self, raw):
        self.sent.append(json.loads(raw)["envelope_id"])


# What POST /v1/realtime/connections answers, with status 400, for a cursor it
# will not resume from (apps/convex/src/realtime/openRealtimeConnectionPrepare.ts).
SERVER_RESUME_REJECTIONS = [
    ("wake_policy_changed", "Agent realtime wake policy changed; open a new connection without resume_from."),
    ("invalid_request", "Realtime resume cursor is invalid. Reconnect without resume_from to start from current live events."),
    ("invalid_request", "resume_from.cursor must have a valid Ando signature; open a new connection without resume_from."),
    ("invalid_request", "resume_from.cursor must have at least 1 second of remaining validity; open a new connection without resume_from"),
    ("cursor_too_old", "resume_from.cursor is outside the retained replay window"),
    ("cursor_not_found", "resume_from.cursor was not found in the retained replay window"),
    ("unauthorized_cursor", "resume_from.cursor is not authorized for the authenticated agent credential"),
    ("subscription_mismatch", "resume_from.cursor does not match the requested realtime subscription"),
    ("unsupported_event", "resume_from.cursor references an event outside the requested subscription"),
]


class ScriptedHttp:
    """Answers each realtime open from a script and records what was sent."""

    def __init__(self, answers):
        from unittest.mock import MagicMock

        self.answers = list(answers)
        self.bodies = []
        self._response = MagicMock

    async def post(self, endpoint, json=None, headers=None):
        self.bodies.append(json)
        status, body = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        response = self._response(status_code=status)
        response.json.return_value = body
        return response


def ticket_body():
    return {
        "url": "wss://realtime.ando.so/v1/realtime?ticket=t",
        "resume_cursor": "fresh",
        "connection_id": "rtconn_test",
    }


class ReconnectAfterRejectionTests(unittest.IsolatedAsyncioTestCase):
    """An invited agent must come back after any 400 on reconnect (Bravo, 2026-11-26)."""

    async def receive(self, http, sockets, *, saved_cursor="rtcur_v2_saved", until):
        """Run the real receive loop until `until()`; return (cursors saved, sweeps)."""
        from contextlib import asynccontextmanager
        from unittest.mock import MagicMock
        from plugin.transport import AndoTransport, receive_inbox

        transport = AndoTransport(None, VALUE["agent_membership_id"], connection=VALUE)
        transport.http = http
        saved = {"cursor": saved_cursor}
        state = MagicMock()
        state.get.side_effect = saved.get
        state.set.side_effect = saved.__setitem__
        sweeps = []
        inbox = MagicMock(approvals_task=None)
        inbox.wake.side_effect = lambda: sweeps.append("sweep")
        inbox.on_event = None
        stop = asyncio.Event()

        async def run():
            await stop.wait()

        inbox.run = run
        opened = []

        @asynccontextmanager
        async def connect(*args, **kwargs):
            socket = sockets[min(len(opened), len(sockets) - 1)]
            opened.append(socket)
            yield socket

        with patch("plugin.transport.websocket_connect", connect), patch(
            "plugin.transport.verify_ticket"
        ), patch("plugin.transport.asyncio.wait", wait_without_sleeping):
            receiver = asyncio.create_task(
                receive_inbox(transport, state, inbox, lambda: None)
            )
            for _ in range(2000):
                if until(opened, sweeps) or receiver.done():
                    break
                await asyncio.sleep(0)
            failure = receiver.exception() if receiver.done() else None
            receiver.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await receiver
        return saved, sweeps, opened, failure

    async def test_forced_drop_then_any_resume_400_reconnects_and_sweeps_the_inbox(self):
        for code, message in SERVER_RESUME_REJECTIONS:
            with self.subTest(code=code, message=message):
                sent = []
                # Socket 1 is closed by the server, as on a wake policy change.
                dropped = FakeSocket(
                    [{"type": "disconnect", "reason": "temporary_unavailable",
                      "retry_after_seconds": 2, "resume_cursor": "rtcur_v2_dead"}],
                    sent,
                )
                http = ScriptedHttp([
                    (200, ticket_body()),
                    (400, {"error": {"code": code, "message": message}}),
                    (200, ticket_body()),
                ])
                saved, sweeps, opened, failure = await self.receive(
                    http, [dropped, FakeSocket([], sent)],
                    until=lambda opened, sweeps: len(opened) == 2 and len(sweeps) == 2,
                )
                self.assertIsNone(failure)
                # Reconnect sent the dead cursor, got the 400, then opened without one.
                self.assertEqual(
                    [body.get("resume_from") for body in http.bodies],
                    [{"cursor": "rtcur_v2_saved"}, {"cursor": "rtcur_v2_dead"}, None],
                )
                self.assertEqual(len(opened), 2)
                # The new socket swept the inbox, and the dead cursor is gone.
                self.assertEqual(sweeps, ["sweep", "sweep"])
                self.assertEqual(saved["cursor"], "fresh")

    async def test_a_400_without_a_cursor_is_retried_with_backoff_until_it_clears(self):
        refused = (400, {"error": {"code": "invalid_request", "message": "try later"}})
        http = ScriptedHttp([refused, refused, refused, (200, ticket_body())])
        saved, sweeps, opened, failure = await self.receive(
            http, [FakeSocket([], [])], saved_cursor=None,
            until=lambda opened, sweeps: len(opened) == 1 and len(sweeps) == 1,
        )
        self.assertIsNone(failure)
        self.assertEqual(len(http.bodies), 4)
        self.assertEqual(sweeps, ["sweep"])
        self.assertEqual(WAITS[-3:], [1, 2, 4])

    async def test_a_revoked_credential_still_stops_the_receiver(self):
        from plugin.protocol import SetupRequired
        from plugin.transport import ReplayRejected

        for status in (401, 403, 404):
            http = ScriptedHttp([(status, {"error": {"code": "unauthorized"}})])
            saved, sweeps, opened, failure = await self.receive(
                http, [FakeSocket([], [])], until=lambda opened, sweeps: False,
            )
            self.assertIsInstance(failure, SetupRequired)
            self.assertNotIsInstance(failure, ReplayRejected)
            self.assertEqual(len(http.bodies), 1)
            self.assertEqual(saved["cursor"], "rtcur_v2_saved")


WAITS = []
_real_wait = asyncio.wait


async def wait_without_sleeping(tasks, timeout=None, return_when=asyncio.ALL_COMPLETED):
    """receive_inbox's backoff wait, recorded and collapsed to one loop turn."""
    if timeout is None:
        return await _real_wait(tasks, return_when=return_when)
    WAITS.append(timeout)
    return await _real_wait(tasks, timeout=0, return_when=return_when)


class InboxReconnectTests(unittest.IsolatedAsyncioTestCase):
    """A long Hermes turn must survive the socket dropping under it."""

    async def test_socket_drop_mid_turn_reconnects_without_abandoning_the_turn(self):
        from contextlib import asynccontextmanager
        from unittest.mock import AsyncMock, MagicMock
        from plugin.inbox import InboxRecovery
        from plugin.transport import receive_inbox
        from test_delivery import event

        sent = []
        sockets = [FakeSocket([event()], sent), FakeSocket([], sent)]
        opened = []

        @asynccontextmanager
        async def connect(*args, **kwargs):
            socket = sockets[len(opened)]
            opened.append(socket)
            yield socket

        transport = MagicMock(connection={"receiver_id": "receiver"})
        transport.ticket = AsyncMock(return_value={"url": "wss://x", "resume_cursor": "floor"})
        delivery = MagicMock(workspace_id="workspace", membership_id="agent")
        inbox = InboxRecovery(transport, delivery)
        turn = asyncio.Event()
        sweeps = []

        async def sweep():
            sweeps.append("started")
            if len(sweeps) == 1:  # a turn longer than the socket lives
                await turn.wait()
            sweeps.append("finished")

        inbox.sweep = sweep
        with patch("plugin.transport.websocket_connect", connect):
            receiver = asyncio.create_task(
                receive_inbox(transport, MagicMock(), inbox, lambda: None)
            )
            while not (sent and sweeps):
                await asyncio.sleep(0)
            # The event is acknowledged while its turn is still running.
            self.assertEqual(sent, ["envelope-event-1"])
            self.assertEqual(sweeps, ["started"])
            opened[0].drop.set()
            while len(opened) < 2:
                await asyncio.sleep(0.01)
            # The socket reconnected; the turn was not cancelled with it.
            self.assertEqual(sweeps, ["started"])
            turn.set()
            # The new socket's wake sweeps the inbox again after the turn.
            while len(sweeps) < 4:
                await asyncio.sleep(0)
            self.assertEqual(sweeps, ["started", "finished", "started", "finished"])
            receiver.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await receiver

    async def test_inbox_worker_failure_stops_receiving(self):
        from contextlib import asynccontextmanager
        from unittest.mock import AsyncMock, MagicMock
        from plugin.inbox import InboxRecovery
        from plugin.protocol import SetupRequired
        from plugin.transport import receive_inbox

        socket = FakeSocket([], [])

        @asynccontextmanager
        async def connect(*args, **kwargs):
            yield socket

        transport = MagicMock(connection={"receiver_id": "receiver"})
        transport.ticket = AsyncMock(return_value={"url": "wss://x", "resume_cursor": "floor"})
        inbox = InboxRecovery(transport, MagicMock(workspace_id="workspace", membership_id="agent"))
        inbox.sweep = AsyncMock(side_effect=SetupRequired("execution conflict"))
        with patch("plugin.transport.websocket_connect", connect):
            with self.assertRaises(SetupRequired):
                await asyncio.wait_for(
                    receive_inbox(transport, MagicMock(), inbox, lambda: None), 5
                )

    async def test_receive_socket_preserves_setup_required_when_error_send_fails(self):
        from unittest.mock import MagicMock
        from plugin.protocol import SetupRequired
        from plugin.transport import receive_socket

        class FailingSendSocket:
            def __init__(self, frames):
                self._frames = iter(frames)

            def __aiter__(self):
                return self

            async def __anext__(self):
                try:
                    return next(self._frames)
                except StopIteration:
                    raise StopAsyncIteration

            async def send(self, payload):
                raise ConnectionError("socket already closed")

        frame = json.dumps(
            {
                "type": "event",
                "envelope_id": "env-1",
                "payload": {"id": "evt-1", "type": "message.created"},
            }
        )

        async def fail_permanently(_frame):
            raise SetupRequired("permanent failure")

        with self.assertRaisesRegex(SetupRequired, "permanent failure"):
            await receive_socket(FailingSendSocket([frame]), MagicMock(), fail_permanently)

    async def test_disconnect_with_null_retry_after_seconds_returns_zero(self):
        from unittest.mock import AsyncMock, MagicMock
        from plugin.transport import receive_socket

        frame = {
            "type": "disconnect",
            "reason": "server_restart",
            "retry_after_seconds": None,
        }
        delay = await receive_socket(FakeSocket([frame], []), MagicMock(), AsyncMock())
        self.assertEqual(delay, 0.0)

    async def test_receive_inbox_checks_worker_done_after_backoff_without_new_ticket(
        self,
    ):
        from contextlib import asynccontextmanager
        from unittest.mock import AsyncMock, MagicMock
        from plugin.inbox import InboxRecovery
        from plugin.protocol import SetupRequired
        from plugin.transport import receive_inbox

        @asynccontextmanager
        async def connect(*args, **kwargs):
            yield FakeSocket(
                [
                    {
                        "type": "disconnect",
                        "reason": "server_restart",
                        "retry_after_seconds": 0.05,
                    }
                ],
                [],
            )

        transport = MagicMock(connection={"receiver_id": "receiver"})
        transport.ticket = AsyncMock(
            return_value={"url": "wss://x", "resume_cursor": "floor"}
        )
        inbox = InboxRecovery(
            transport, MagicMock(workspace_id="workspace", membership_id="agent")
        )

        async def fail_during_backoff():
            await asyncio.sleep(0.01)
            raise SetupRequired("worker failed during backoff")

        inbox.sweep = fail_during_backoff
        with patch("plugin.transport.websocket_connect", connect):
            with self.assertRaisesRegex(SetupRequired, "worker failed during backoff"):
                await asyncio.wait_for(
                    receive_inbox(transport, MagicMock(), inbox, lambda: None), 5
                )
        self.assertEqual(transport.ticket.await_count, 1)
