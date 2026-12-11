"""A coordinator releases a stopped session's name to its replacement (issue #61).

Each ``Switchboard`` on the shared database stands in for one stdio process.
"""

import gc
import time
import weakref

import anyio
import pytest
from mcp.server.mcpserver.exceptions import ToolError
from test_server import FakeCtx, FakeSession

import switchboard_relay.server as server_mod
from switchboard_relay.server import Switchboard
from switchboard_relay.store import Store


def _session(path, name="", **kwargs):
    board = Switchboard(Store(path), stdio=True, **kwargs)
    ctx = FakeCtx(FakeSession())
    if name:
        board.register(ctx, name)
    return board, ctx


@pytest.fixture()
def db(tmp_path):
    return tmp_path / "board.db"


def _listed(board, ctx):
    return {p["name"] for p in board.participants(ctx)["participants"]}


def test_replacement_takes_the_name_and_all_unacknowledged_mail(db):
    lead, lc = _session(db, "lead")
    old, oc = _session(db, "worker-2")
    new, nc = _session(db)
    lead.send(lc, "worker-2", "claimed, never acked")
    claimed = old.inbox(oc)["messages"][0]
    queued = lead.send(lc, "worker-2", "never read")["id"]
    with pytest.raises(ToolError, match="name_in_use"):
        new.register(nc, "worker-2")

    assert lead.release(lc, "worker-2") == {
        "ok": True,
        "released": "worker-2",
        "was_registered": True,
    }
    assert "worker-2" not in _listed(lead, lc)
    assert lead.status(lc, claimed["id"])["status"] == "queued"

    assert new.register(nc, "worker-2")["you"] == "worker-2"
    got = new.inbox(nc)["messages"]
    assert [m["id"] for m in got] == [claimed["id"], queued]
    assert got[0]["receipt"] != claimed["receipt"]


def test_acknowledged_mail_is_not_redelivered(db):
    lead, lc = _session(db, "lead")
    old, oc = _session(db, "worker-2")
    lead.send(lc, "worker-2", "handled")
    message = old.inbox(oc)["messages"][0]
    old.ack(oc, message["id"], message["receipt"])
    lead.release(lc, "worker-2")
    new, nc = _session(db, "worker-2")
    assert new.inbox(nc)["messages"] == []
    assert lead.status(lc, message["id"])["status"] == "acknowledged"


@pytest.mark.parametrize("replaced", [False, True])
def test_old_holder_is_refused_and_cannot_take_the_name_back(db, replaced):
    lead, lc = _session(db, "lead")
    old, oc = _session(db, "worker-2")
    lead.release(lc, "worker-2")
    if replaced:
        _session(db, "worker-2")

    with pytest.raises(ToolError, match="name_released"):
        old.inbox(oc)
    with pytest.raises(ToolError, match="name_released"):
        old.send(oc, "lead", "still here")
    with pytest.raises(ToolError, match="name_released"):
        old.register(oc)
    with pytest.raises(ToolError, match="name_released"):
        old.register(oc, "worker-2")

    assert old.register(oc, "worker-2b")["you"] == "worker-2b"
    assert old.inbox(oc)["you"] == "worker-2b"
    with pytest.raises(ToolError, match="name_released"):
        old.register(oc, "worker-2")


def test_listing_participants_does_not_let_a_released_session_rejoin(db, monkeypatch):
    monkeypatch.setenv("SWITCHBOARD_NAME", "worker-2")
    old, oc = _session(db, automatic=True)
    old.inbox(oc)
    monkeypatch.delenv("SWITCHBOARD_NAME")
    lead, lc = _session(db, "lead")
    # The first session on a board coordinates it, so hand the role to "lead".
    lead.protocol.transfer("lead", 1, time.time())
    lead.release(lc, "worker-2")

    assert "worker-2" not in _listed(old, oc)
    with pytest.raises(ToolError, match="name_released"):
        old.inbox(oc)
    assert "worker-2" not in _listed(lead, lc)


async def test_old_process_leaves_its_replacement_alone(db, monkeypatch):
    lead, lc = _session(db, "lead")
    old, oc = _session(db, "worker-2")
    lead.release(lc, "worker-2")
    new, nc = _session(db, "worker-2")

    def row():
        return next(p for p in new.store.participants(now=time.time()) if p.name == "worker-2")

    before = row()
    monkeypatch.setattr(server_mod, "_now", lambda: before.last_seen + 5)
    assert old._keepalive_conns() == 0
    old.participants(oc)
    with pytest.raises(ToolError, match="name_released"):
        await old.wait(oc, 0)
    assert (row().last_seen, row().last_active) == (before.last_seen, before.last_active)
    monkeypatch.undo()

    lead.send(lc, "worker-2", "for the replacement")
    old._push_enabled = True
    assert await old._watch_tick() == 0
    assert old.unregister(oc)["was_registered"] is False
    assert "worker-2" in _listed(lead, lc)
    assert new.inbox(nc)["count"] == 1


def test_unregister_does_not_lift_the_bar(db, monkeypatch):
    lead, lc = _session(db, "lead")
    monkeypatch.setenv("SWITCHBOARD_NAME", "worker-2")
    old, oc = _session(db)
    old.inbox(oc)
    lead.release(lc, "worker-2")
    old.unregister(oc)
    with pytest.raises(ToolError, match="name_released"):
        old.register(oc, "worker-2")

    _session(db, "worker-2")
    old.unregister(oc)  # nothing bound: must not remove the replacement by env name
    assert "worker-2" in _listed(lead, lc)


async def test_wait_in_progress_cannot_claim_the_replacements_mail(db):
    lead, lc = _session(db, "lead")
    old, oc = _session(db, "worker-2")
    new, nc = _session(db)

    async def release_and_replace():
        await anyio.sleep(0.05)
        lead.release(lc, "worker-2")
        new.register(nc, "worker-2")
        lead.send(lc, "worker-2", "for the replacement")

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(release_and_replace)
            with pytest.raises(ToolError, match="name_released"):
                await old.wait(oc, 5)
    assert new.inbox(nc)["messages"][0]["body"] == "for the replacement"


@pytest.mark.parametrize("replaced", [False, True])
async def test_standby_in_progress_ends_quietly_when_released(db, replaced):
    lead, lc = _session(db, "lead")
    old, oc = _session(db, "worker-2")
    old.standby(oc)

    async def release():
        await anyio.sleep(0.05)
        lead.release(lc, "worker-2")
        if replaced:
            _session(db, "worker-2")
            lead.send(lc, "worker-2", "for the replacement")

    with anyio.fail_after(10):
        async with anyio.create_task_group() as tg:
            tg.start_soon(release)
            assert await old.codex_standby(oc, 30) == {"continue": True}


def test_multi_client_server_drops_a_released_connection(db):
    board = Switchboard(Store(db))
    lead, old, new = (FakeCtx(FakeSession()) for _ in range(3))
    board.register(lead, "lead")
    board.register(old, "worker-2")
    board.release(lead, "worker-2")
    board.register(new, "worker-2")  # keeps the name live

    assert board._sid(old) not in board._conns
    with pytest.raises(ToolError, match="name_released"):
        board.register(old, "worker-2")  # still open, so still barred

    connection = weakref.ref(old.session._connection)
    del old
    gc.collect()
    assert connection() is None


def test_only_the_coordinator_can_release(db):
    _session(db, "lead")  # first in, so it coordinates
    old, oc = _session(db, "worker-2")
    peer, pc = _session(db, "peer")
    with pytest.raises(ToolError, match="coordinator_required"):
        peer.release(pc, "worker-2")
    assert old.inbox(oc)["you"] == "worker-2"


def test_release_edge_cases(db):
    lead, lc = _session(db, "lead")
    assert lead.release(lc, "nobody")["was_registered"] is False
    with pytest.raises(ToolError, match="cannot_release_self"):
        lead.release(lc, "lead")
    with pytest.raises(ToolError, match="name"):
        lead.release(lc, "  ")
    # A pre-lease relay only writes the participant row.
    lead.store.register("legacy", now=time.time())
    assert lead.release(lc, "legacy")["was_registered"] is True
    assert "legacy" not in _listed(lead, lc)
    assert _session(db, "legacy")[0]
