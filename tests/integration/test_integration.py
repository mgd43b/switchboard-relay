"""Integration tests: drive the switchboard-relay tools over a real MCP transport.

Two independent client sessions connect to one MCPServer through the SDK's
in-memory client/server pipe, so each has its own MCP session (distinct
identity) while sharing the same durable store -- exactly the shape of two
Codex, Claude Code, or mixed MCP sessions talking through switchboard-relay.
This is the wire-level proof of the acceptance criteria (register -> send ->
inbox -> reply, TTL expiry, wait()).
"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager

import anyio
from mcp.client.session import ClientSession
from mcp.shared.memory import create_client_server_memory_streams

from switchboard_relay.server import build_server
from switchboard_relay.store import Store


@asynccontextmanager
async def connect(mcp):
    """Yield an initialized ClientSession wired to `mcp` over an in-memory pipe.

    mcp 2.x dropped `mcp.shared.memory.create_connected_server_and_client_session`
    with no replacement, so we rebuild it on `create_client_server_memory_streams`,
    the primitive that did survive. Each call is one distinct MCP session, which is
    what these tests turn on: switchboard identity is per session, not per server.
    """
    async with create_client_server_memory_streams() as (client_streams, server_streams):
        client_read, client_write = client_streams
        server_read, server_write = server_streams
        low = mcp._lowlevel_server  # the lowlevel Server that MCPServer wraps

        async with anyio.create_task_group() as tg:
            tg.start_soon(
                lambda: low.run(
                    server_read,
                    server_write,
                    low.create_initialization_options(),
                    raise_exceptions=False,
                )
            )
            try:
                async with ClientSession(
                    read_stream=client_read, write_stream=client_write
                ) as session:
                    await session.initialize()
                    yield session
            finally:
                tg.cancel_scope.cancel()


def make_board(tmp_path, *, ttl: float = 300.0):
    return build_server(Store(tmp_path / "switchboard.db"), ttl=ttl)


def data(result):
    """Return a tool call's structured payload, asserting it did not error."""
    assert not result.is_error, _text(result)
    return result.structured_content


def _text(result):
    return result.content[0].text if result.content else "<no content>"


@asynccontextmanager
async def sessions(mcp, n: int = 2):
    """Open `n` concurrent client sessions against one server."""
    if n == 2:
        async with connect(mcp) as a, connect(mcp) as b:
            yield a, b
    elif n == 3:
        async with connect(mcp) as a, connect(mcp) as b, connect(mcp) as c:
            yield a, b, c
    else:  # pragma: no cover
        raise ValueError(n)


# -- acceptance criterion 2: two-way lead/worker round trip -----------------


async def test_lead_worker_round_trip(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, b):
        assert (
            data(await a.call_tool("register", {"name": "lead", "role": "coordinator"}))["you"]
            == "lead"
        )
        assert (
            data(await b.call_tool("register", {"name": "worker:x", "role": "worker"}))["you"]
            == "worker:x"
        )

        sent = data(await b.call_tool("send", {"to": "lead", "body": "what is 2+2?"}))
        qid = sent["id"]
        assert isinstance(qid, int)

        got = data(await a.call_tool("inbox", {}))
        assert got["count"] == 1
        msg = got["messages"][0]
        assert msg["body"] == "what is 2+2?"
        assert msg["from"] == "worker:x"

        # Lead replies, threading on the question id.
        data(await a.call_tool("send", {"to": "worker:x", "body": "4", "reply_to": qid}))
        reply = data(await b.call_tool("inbox", {}))
        assert reply["count"] == 1
        assert reply["messages"][0]["body"] == "4"
        assert reply["messages"][0]["reply_to"] == qid


async def test_tools_advertise_codex_approval_hints(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (client, _peer):
        tools = {tool.name: tool for tool in (await client.list_tools()).tools}

        assert tools["participants"].annotations.read_only_hint is False
        assert tools["participants"].annotations.idempotent_hint is False
        assert tools["participants"].annotations.open_world_hint is False
        assert tools["register"].annotations.read_only_hint is False
        assert tools["register"].annotations.idempotent_hint is False
        assert tools["standby"].annotations.idempotent_hint is True
        assert tools["codex_standby"].annotations.read_only_hint is False
        assert tools["codex_standby"].annotations.destructive_hint is False
        assert tools["send"].annotations.destructive_hint is True
        assert tools["inbox"].annotations.destructive_hint is True
        assert tools["wait"].annotations.destructive_hint is True
        assert tools["ask"].annotations.destructive_hint is True
        assert tools["ack"].annotations.idempotent_hint is True
        assert tools["status"].annotations.destructive_hint is False
        assert tools["unregister"].annotations.idempotent_hint is True
        assert tools["release"].annotations.destructive_hint is True
        assert tools["release"].annotations.idempotent_hint is False


async def test_codex_standby_tools_work_over_the_wire(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (lead, worker):
        data(await lead.call_tool("register", {"name": "lead"}))
        data(await worker.call_tool("register", {"name": "worker"}))

        assert data(await lead.call_tool("codex_standby", {"timeout_s": 0})) == {"continue": True}
        assert data(await lead.call_tool("standby", {"enabled": True}))["standby"] is True
        empty = data(await lead.call_tool("codex_standby", {"timeout_s": 0}))
        assert empty["decision"] == "block"

        data(await worker.call_tool("send", {"to": "lead", "body": "wake"}))
        wake = data(await lead.call_tool("codex_standby", {"timeout_s": 0}))
        assert wake["decision"] == "block"
        assert data(await lead.call_tool("inbox", {}))["messages"][0]["body"] == "wake"
        assert data(await lead.call_tool("standby", {"enabled": False}))["standby"] is False


async def test_inbox_claims_by_default_peek_does_not(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, b):
        data(await a.call_tool("register", {"name": "lead"}))
        data(await b.call_tool("register", {"name": "worker"}))
        data(await b.call_tool("send", {"to": "lead", "body": "m1"}))

        assert data(await a.call_tool("inbox", {"peek": True}))["count"] == 1
        assert data(await a.call_tool("inbox", {"peek": True}))["count"] == 1  # still there
        assert data(await a.call_tool("inbox", {}))["count"] == 1  # claims
        assert data(await a.call_tool("inbox", {}))["count"] == 0  # gone


async def test_participants_lists_both(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, b):
        data(await a.call_tool("register", {"name": "lead", "role": "coordinator"}))
        data(await b.call_tool("register", {"name": "worker:1", "role": "worker"}))
        parts = data(await a.call_tool("participants", {}))
        names = {p["name"] for p in parts["participants"]}
        assert names == {"lead", "worker:1"}
        assert parts["count"] == 2


# -- acceptance criterion 4: TTL expiry, end to end -------------------------


async def test_participant_expires_after_ttl(tmp_path):
    # A short TTL keeps the test fast, but not so short that ordinary scheduling
    # jitter on a loaded CI runner can exceed it: participants() heartbeats the
    # caller and then queries liveness, and if the process is descheduled for
    # longer than the TTL *between* those two steps, the just-touched caller is
    # wrongly pruned. 1s comfortably clears that jitter while still expiring an
    # idle peer within the ~1.5s sleep below.
    #
    # A connected session is kept alive by the server's keepalive, so "ghost"
    # is a peer whose process has gone: a participant row nothing refreshes.
    mcp = make_board(tmp_path, ttl=1.0)
    async with connect(mcp) as watcher:
        Store(tmp_path / "switchboard.db").register("ghost", "", now=time.time())
        data(await watcher.call_tool("register", {"name": "watcher"}))
        # Both live immediately.
        names = {
            p["name"] for p in data(await watcher.call_tool("participants", {}))["participants"]
        }
        assert "ghost" in names

        # ghost never heartbeats; watcher stays connected. After the TTL passes,
        # ghost drops out while watcher remains.
        await asyncio.sleep(1.5)
        parts = data(await watcher.call_tool("participants", {}))
        names = {p["name"] for p in parts["participants"]}
        assert "ghost" not in names
        assert "watcher" in names


# -- wait() -----------------------------------------------------------------


async def test_wait_times_out_cleanly(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, _b):
        data(await a.call_tool("register", {"name": "lead"}))
        out = data(await a.call_tool("wait", {"timeout_s": 0.3}))
        assert out["timed_out"] is True
        assert out["messages"] == []


async def test_wait_returns_message_on_arrival(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, b):
        data(await a.call_tool("register", {"name": "lead"}))
        data(await b.call_tool("register", {"name": "worker"}))

        async def deliver():
            await asyncio.sleep(0.2)
            await b.call_tool("send", {"to": "lead", "body": "async hello"})

        waiter = asyncio.create_task(a.call_tool("wait", {"timeout_s": 5.0}))
        deliverer = asyncio.create_task(deliver())
        result = await waiter
        await deliverer

        out = data(result)
        assert out["timed_out"] is False
        assert [m["body"] for m in out["messages"]] == ["async hello"]


# -- ask (request/response) -------------------------------------------------


async def test_ask_round_trip(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (worker, lead):
        data(await worker.call_tool("register", {"name": "worker:x", "role": "worker"}))
        data(await lead.call_tool("register", {"name": "lead"}))

        async def answer():
            got = data(await lead.call_tool("wait", {"timeout_s": 5.0}))
            q = got["messages"][0]
            await lead.call_tool("send", {"to": q["from"], "body": "42", "reply_to": q["id"]})

        answerer = asyncio.create_task(answer())
        result = data(
            await worker.call_tool("ask", {"to": "lead", "body": "the answer?", "timeout_s": 5.0})
        )
        await answerer

        assert result["timed_out"] is False
        assert result["reply"]["body"] == "42"
        assert result["reply"]["reply_to"] == result["question_id"]
        reply = result["reply"]
        assert data(await lead.call_tool("status", {"id": reply["id"]}))["status"] == "leased"
        ack = data(await worker.call_tool("ack", {"id": reply["id"], "receipt": reply["receipt"]}))
        assert ack["ok"]
        assert data(await lead.call_tool("status", {"id": reply["id"]}))["status"] == "acknowledged"


async def test_broadcast_over_the_wire(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp, 3) as (lead, w1, w2):
        data(await lead.call_tool("register", {"name": "lead"}))
        data(await w1.call_tool("register", {"name": "worker:1", "role": "worker"}))
        data(await w2.call_tool("register", {"name": "worker:2", "role": "worker"}))

        out = data(await lead.call_tool("broadcast", {"body": "standup in 5"}))
        assert out["count"] == 2
        assert [m["body"] for m in data(await w1.call_tool("inbox", {}))["messages"]] == [
            "standup in 5"
        ]
        assert [m["body"] for m in data(await w2.call_tool("inbox", {}))["messages"]] == [
            "standup in 5"
        ]


async def test_unregister_over_the_wire(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, b):
        data(await a.call_tool("register", {"name": "lead"}))
        data(await b.call_tool("register", {"name": "worker"}))
        out = data(await a.call_tool("unregister", {}))
        assert out["was_registered"] is True
        assert out["you"] == "lead"
        parts = data(await b.call_tool("participants", {}))
        assert "lead" not in {p["name"] for p in parts["participants"]}


# -- role addressing --------------------------------------------------------


async def test_role_addressed_message(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (lead, worker):
        data(await lead.call_tool("register", {"name": "lead"}))
        data(await worker.call_tool("register", {"name": "worker:7", "role": "worker"}))
        data(await lead.call_tool("send", {"to": "worker", "body": "any worker?"}))
        got = data(await worker.call_tool("inbox", {}))
        assert [m["body"] for m in got["messages"]] == ["any worker?"]


# -- errors -----------------------------------------------------------------


async def test_unregistered_session_gets_helpful_error(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, _b):
        res = await a.call_tool("inbox", {})
        assert res.is_error
        assert "not registered" in _text(res).lower()


async def test_send_without_registration_errors(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (a, _b):
        res = await a.call_tool("send", {"to": "lead", "body": "hi"})
        assert res.is_error


# -- turn injection: channel capability + self-watch over the wire ----------


async def test_channel_capability_advertised_and_push_is_harmless(tmp_path):
    """Turn injection's wire-level invariants over a real MCP session:

    * the server advertises the ``claude/channel`` capability in the initialize
      handshake, which is what makes a real Claude Code client subscribe;
    * the self-watch loop pushes a Channels notification to its own client, and a
      *generic* MCP client (which, unlike Claude Code, never registered a handler
      for the custom method) simply drops it -- so push is best-effort and never
      breaks the session; the durable row is untouched and still drains.
    """
    mcp = build_server(Store(tmp_path / "switchboard.db"), ttl=300)
    mcp._switchboard_relay._push_enabled = True  # run the self-watch loop
    async with sessions(mcp) as (lead, worker):
        # The capability the client sees on the wire (same field the SDK's own
        # capability checks read); its presence is what a channel client keys on.
        caps = lead.server_capabilities
        assert caps is not None and (caps.experimental or {}).get("claude/channel") == {}

        data(await lead.call_tool("register", {"name": "lead"}))
        data(await worker.call_tool("register", {"name": "worker"}))
        data(await worker.call_tool("send", {"to": "lead", "body": "ping"}))

        # The watcher pushes a channel notification to lead's own client, which
        # the generic SDK client drops; the session is unharmed and the durable
        # message still drains.
        await asyncio.sleep(0.2)  # let the notification propagate + be dropped
        got = data(await lead.call_tool("inbox", {}))
        assert [m["body"] for m in got["messages"]] == ["ping"]


async def test_stdio_lifespan_starts_self_watch(tmp_path, monkeypatch):
    """The MCPServer lifespan actually starts the self-watch loop under real run().

    A stdio server with push enabled runs a background watcher (started by the
    server lifespan) that polls the shared board and self-nudges its own client
    -- turn injection with no daemon. We spy on ``_watch_tick`` to prove the loop
    is wired up and running, without depending on the client understanding the
    custom channel notification.
    """
    mcp = build_server(Store(tmp_path / "switchboard.db"), ttl=300)
    sb = mcp._switchboard_relay
    sb._push_enabled = True  # equivalent to launching with SWITCHBOARD_PUSH=1

    ticks = 0
    original = sb._watch_tick

    async def spy(**kwargs):
        nonlocal ticks
        ticks += 1
        return await original(**kwargs)

    monkeypatch.setattr(sb, "_watch_tick", spy)

    async with sessions(mcp) as (a, _b):
        data(await a.call_tool("register", {"name": "lead"}))
        for _ in range(250):  # up to ~5s for the lifespan-started loop to tick
            if ticks:
                break
            await asyncio.sleep(0.02)

    assert ticks >= 1  # the lifespan actually started and ran the watcher


async def test_inbox_resource_requires_opt_in_and_single_client_stdio(tmp_path, monkeypatch):
    store = Store(tmp_path / "switchboard.db")
    monkeypatch.setenv("SWITCHBOARD_INBOX_SUBSCRIPTIONS", "0")
    async with connect(build_server(store, stdio=True)) as client:
        assert (await client.list_resources()).resources == []

    monkeypatch.setenv("SWITCHBOARD_INBOX_SUBSCRIPTIONS", "1")
    async with connect(build_server(store)) as client:
        assert (await client.list_resources()).resources == []

    async with connect(build_server(store, stdio=True)) as client:
        [resource] = (await client.list_resources()).resources
        assert str(resource.uri) == "switchboard://inbox"
        store.send("listener", "pending", sender="lead", now=time.time())
        [contents] = (await client.read_resource(resource.uri)).contents
        assert json.loads(contents.text) == {"available": False}
        data(await client.call_tool("register", {"name": "listener"}))
        [contents] = (await client.read_resource(resource.uri)).contents
        assert json.loads(contents.text) == {"available": True}
        data(await client.call_tool("unregister", {}))
        [contents] = (await client.read_resource(resource.uri)).contents
        assert json.loads(contents.text) == {"available": False}


# -- durability across a "restart" ------------------------------------------


async def test_messages_persist_across_server_restart(tmp_path):
    # First server instance: queue a message for a name that never reads it.
    mcp1 = make_board(tmp_path)
    async with sessions(mcp1) as (a, _b):
        data(await a.call_tool("register", {"name": "sender"}))
        data(await a.call_tool("send", {"to": "lead", "body": "still here after restart"}))

    # Fresh server over the same DB file (simulating a process restart).
    mcp2 = make_board(tmp_path)
    async with sessions(mcp2) as (a, _b):
        data(await a.call_tool("register", {"name": "lead"}))
        got = data(await a.call_tool("inbox", {}))
        assert [m["body"] for m in got["messages"]] == ["still here after restart"]


async def test_task_handoff_retry_and_cooperative_cancellation(tmp_path):
    async with sessions(make_board(tmp_path), n=3) as (lead, first, second):
        for client, name, role in (
            (lead, "lead", ""),
            (first, "one", "worker"),
            (second, "two", "worker"),
        ):
            data(await client.call_tool("register", {"name": name, "role": role}))

        task = data(
            await lead.call_tool(
                "task_submit",
                {
                    "role": "worker",
                    "scope": "Fix the broken test",
                    "owned_paths": ["test.py"],
                    "acceptance_criteria": ["Pass"],
                    "expected_evidence": "Test output",
                },
            )
        )
        task_id = task["id"]
        assert (await lead.call_tool("task_list", {"limit": 0})).is_error
        one = data(await first.call_tool("task_claim", {}))["task"]
        previous = {"id": task_id, "receipt": one["receipt"]}
        data(
            await first.call_tool(
                "task_update",
                {
                    **previous,
                    "action": "blocked",
                    "note": "Waiting for a fixture",
                },
            )
        )
        [blocked] = data(
            await lead.call_tool(
                "task_list",
                {
                    "state": "blocked",
                    "submitter": "lead",
                    "role": "worker",
                },
            )
        )["tasks"]
        assert blocked["owner"] == "one" and blocked["blocker"] == "Waiting for a fixture"
        assert "receipt" not in blocked and "attempts" not in blocked

        released = data(
            await first.call_tool(
                "task_update",
                {
                    **previous,
                    "action": "release",
                    "note": "Fixture available on disk",
                },
            )
        )["task"]
        assert released["status"] == "queued"
        two = data(await second.call_tool("task_claim", {}))["task"]
        assert two["id"] == task_id
        assert two["attempts"][0]["status"] == "released"
        assert two["attempts"][0]["updates"][-1]["note"] == "Fixture available on disk"
        assert not data(
            await first.call_tool(
                "task_update",
                {
                    **previous,
                    "action": "completed",
                    "note": "stale",
                },
            )
        )["ok"]
        current = {"id": task_id, "receipt": two["receipt"]}
        failed = data(
            await second.call_tool(
                "task_update",
                {
                    **current,
                    "action": "failed",
                    "note": "The fixture was wrong",
                },
            )
        )["task"]
        retry = {"id": task_id, "attempt": failed["attempt"], "note": "Use the new fixture"}
        assert not data(await first.call_tool("task_retry", retry))["ok"]
        for _ in range(2):
            assert data(await lead.call_tool("task_retry", retry))["task"]["status"] == "queued"

        three = data(await first.call_tool("task_claim", {}))["task"]
        assert len(three["attempts"]) == 3
        assert not data(await lead.call_tool("task_retry", retry))["ok"]
        assert not data(await second.call_tool("task_cancel", {"id": task_id}))["ok"]
        cancelled = data(
            await lead.call_tool(
                "task_cancel",
                {
                    "id": task_id,
                    "note": "The fix is no longer needed",
                },
            )
        )["task"]
        assert cancelled["status"] == "cancel_requested" and cancelled["owner"] == "one"
        owner = {"id": task_id, "receipt": three["receipt"]}
        pending = data(await first.call_tool("task_update", {**owner, "action": "renew"}))
        assert not pending["ok"] and pending["error"] == "task_cancel_requested"
        assert data(await second.call_tool("task_claim", {}))["task"] is None

        finished = data(
            await first.call_tool(
                "task_update",
                {
                    **owner,
                    "action": "cancelled",
                    "note": "Stopped work and released the paths",
                },
            )
        )["task"]
        assert finished["status"] == "cancelled"
        assert data(await lead.call_tool("task_status", {"id": task_id})) == finished


async def test_submitter_can_confirm_cancel_after_owning_session_disconnects(tmp_path):
    mcp = make_board(tmp_path)
    async with sessions(mcp) as (lead, worker):
        data(await lead.call_tool("register", {"name": "lead"}))
        data(await worker.call_tool("register", {"name": "worker", "role": "docs"}))
        task = data(
            await lead.call_tool(
                "task_submit",
                {
                    "role": "docs",
                    "scope": "Edit the guide",
                    "owned_paths": ["README.md"],
                    "acceptance_criteria": [],
                    "expected_evidence": "",
                },
            )
        )
        task_id = task["id"]
        claim = data(await worker.call_tool("task_claim", {}))["task"]
        override = {
            "id": task_id,
            "confirm_stopped": True,
            "note": "Verified the worker process stopped",
        }
        assert not data(await lead.call_tool("task_cancel", override))["ok"]
        assert data(await lead.call_tool("task_cancel", {"id": task_id}))["task"]["status"] == (
            "cancel_requested"
        )
        assert not data(await lead.call_tool("task_cancel", override))["ok"]
        assert (await lead.call_tool("task_cancel", {**override, "note": " "})).is_error

        data(await worker.call_tool("unregister", {}))
        async with connect(make_board(tmp_path)) as reconnected:
            data(await reconnected.call_tool("register", {"name": "worker", "role": "docs"}))
            assert not data(
                await reconnected.call_tool(
                    "task_update",
                    {
                        "id": task_id,
                        "receipt": claim["receipt"],
                        "action": "cancelled",
                        "note": "Stopped",
                    },
                )
            )["ok"]
            assert not data(await reconnected.call_tool("task_cancel", override))["ok"]
            result = data(await lead.call_tool("task_cancel", override))["task"]
            assert result["status"] == "cancelled"
            assert result["last_update"]["kind"] == "cancel_confirmed_by_submitter"
            assert result["attempts"][0]["updates"][-1]["note"] == override["note"]
            assert result["owner"] is None and result["cancelled_at"] is not None
            assert data(await reconnected.call_tool("task_claim", {}))["task"] is None

        assert data(await lead.call_tool("task_cancel", override))["task"] == result


async def test_keyed_submissions_survive_sender_reconnect_and_consumer_completion(tmp_path):
    send_args = {"to": "worker", "body": "Check the docs", "idempotency_key": "request-a"}
    task_args = {
        "role": "docs",
        "scope": "Review the examples",
        "owned_paths": ["README.md"],
        "acceptance_criteria": ["Examples pass"],
        "expected_evidence": "Test output",
        "idempotency_key": "request-a",
    }
    async with connect(make_board(tmp_path)) as lead:
        data(await lead.call_tool("register", {"name": "lead"}))
        first_mail = data(await lead.call_tool("send", send_args))
        first_task = data(await lead.call_tool("task_submit", task_args))

    async with sessions(make_board(tmp_path)) as (lead, worker):
        data(await lead.call_tool("register", {"name": "lead"}))
        data(await worker.call_tool("register", {"name": "worker", "role": "docs"}))
        [message] = data(await worker.call_tool("inbox", {}))["messages"]
        assert data(
            await worker.call_tool(
                "ack",
                {
                    "id": message["id"],
                    "receipt": message["receipt"],
                },
            )
        )["ok"]
        task = data(await worker.call_tool("task_claim", {}))["task"]
        assert task["id"] == first_task["id"]
        assert data(
            await worker.call_tool(
                "task_update",
                {
                    "id": task["id"],
                    "receipt": task["receipt"],
                    "action": "completed",
                    "note": "Passed",
                },
            )
        )["ok"]

        assert data(await lead.call_tool("send", send_args))["id"] == first_mail["id"]
        assert data(await lead.call_tool("task_submit", task_args)) == first_task
        assert data(await worker.call_tool("inbox", {}))["messages"] == []
        assert data(await worker.call_tool("task_claim", {}))["task"] is None
        for tool, args in (
            ("send", {**send_args, "body": "Different message"}),
            ("task_submit", {**task_args, "owned_paths": ["different.md"]}),
        ):
            conflict = await lead.call_tool(tool, args)
            assert conflict.is_error and "different payload" in _text(conflict)
        invalid = await lead.call_tool("send", {**send_args, "idempotency_key": "é" * 65})
        assert invalid.is_error and "128 UTF-8 bytes" in _text(invalid)

        other = data(await worker.call_tool("send", send_args))
        assert other["id"] != first_mail["id"]
