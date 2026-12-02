#!/usr/bin/env python3
"""Deterministic in-process tests for event-driven capacity resumption.

The HTTP self-test (``selftest.py``) drives the real API; this script drives
the same runtime objects directly inside one asyncio loop so that the exact
interleavings required by the change are reproducible without wall-clock
races:

  1. waiting drill resumes immediately when capacity is returned by a
     confirmed create failure and by a confirmed delete;
  2. delete failure + retry keeps the capacity held (no premature wake-up);
  3. only waiters whose runnable list contains the freed zone, that have not
     tried that zone, and whose PVC fits the remaining balance are woken;
  4. a release landing exactly while the drill enters the wait is not lost
     (register-under-lock + atomic re-check);
  5. one release resumes multiple waiting drills when the balance allows;
  6. every reservation is made against the actual balance at attempt start,
     so a release racing a brand-new submission can never over-allocate;
  7. after a reset, capacity released in the new generation cannot resume a
     waiter left over from the old generation (epoch guard);
  8. no timed zone re-selection exists: waiters park on an event and make no
     start_failover attempts while no release happens.

Run with the project deps importable, e.g.:
    PYTHONPATH=/tmp/pylibs python3 -I scripts/test_capacity_events.py
"""

from __future__ import annotations

import asyncio
import sys
import time

from app.config import Settings
from app.container import Runtime
from app.schemas import DrillCreate
from app.simcloud import SimCloud
from app.store import Store
from app import provisioner

RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    RESULTS.append((name, bool(cond), detail))
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    return bool(cond)


def build_rt(capacities: dict[str, int], retry_delay: float = 0.05) -> Runtime:
    settings = Settings(
        zone_capacities=dict(capacities),
        create_timeout_seconds=30.0,
        delete_retry_delay_seconds=retry_delay,
        auto_create_delay_seconds=0.2,
        auto_delete_delay_seconds=0.1,
        host="127.0.0.1",
        port=0,
    )
    cloud = SimCloud()
    store = Store(settings, cloud)
    return Runtime(settings=settings, cloud=cloud, store=store)


def submit(rt: Runtime, name: str, zones: list[str], size: int,
           timeout: float = 30.0):
    return asyncio.ensure_future(
        provisioner.submit_drill(
            rt,
            DrillCreate(name=name, zones=zones, size_gib=size,
                        create_timeout_seconds=timeout),
        )
    )


async def pump(tasks: list[asyncio.Task], turns: int = 5) -> None:
    """Let background supervisor tasks run without sleeping on the clock."""
    for _ in range(turns):
        await asyncio.sleep(0)


async def settle_waiting(rt: Runtime, drill_id: str) -> None:
    async def _predicate() -> bool:
        return rt.store.get_drill(drill_id).status == "waiting_capacity"
    await wait_for(_predicate, timeout=5.0, what=f"{drill_id} waiting_capacity")


async def wait_for(predicate, timeout: float, what: str):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return result
        await asyncio.sleep(0.005)
    raise AssertionError(f"timed out waiting for {what}")


def held(rt: Runtime, zone: str) -> int:
    return rt.store.zones[zone].held_gib


# --------------------------------------------------------------------- tests
async def test_resume_on_create_failed_and_deleted() -> None:
    print("\n== T1: resume driven by create-failed release and delete-confirmed release ==")
    rt = build_rt({"az-a": 20, "az-b": 20})

    # Layout before the waiter is submitted:
    #   az-a: holder 10 (pending create) -> 10 free
    #   az-b: neighbour 20 (bound later) -> 0 free, never released in T1
    h = await provisioner.submit_drill(
        rt, DrillCreate(name="holder", zones=["az-a", "az-b"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("holder first attempt lands in az-a", h.attempts[0].zone == "az-a")

    nb = await provisioner.submit_drill(
        rt, DrillCreate(name="neighbour-b", zones=["az-b"], size_gib=20))
    await pump(rt_store_tasks(rt))
    rt.cloud.resolve_create(nb.attempts[0].create_op_id, "created")
    await wait_for(lambda: nb.status == "bound", 5.0, "neighbour bound in az-b")
    check("az-b fully occupied by a 20 GiB neighbour", held(rt, "az-b") == 20)

    # 10 GiB waiter starts in az-a (10 free, exact fit). Its create fails ->
    # its own 10 GiB returns to az-a, but az-a is already tried and az-b has
    # no room, so it parks waiting for the unattempted az-b.
    w = await provisioner.submit_drill(
        rt, DrillCreate(name="waiter", zones=["az-a", "az-b"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("waiter starts in az-a; az-a full and az-b full",
          w.attempts[0].zone == "az-a" and held(rt, "az-a") == 20,
          f"held az-a={held(rt, 'az-a')}")
    rt.cloud.resolve_create(w.attempts[0].create_op_id, "failed", error="backend 500")
    await settle_waiting(rt, w.id)
    check("after its own create failure the waiter parks (az-a tried, az-b full)",
          w.status == "waiting_capacity"
          and [a.zone for a in w.attempts] == ["az-a"],
          f"status={w.status}")
    check("waiter registered only on the unattempted zone az-b",
          rt.store._capacity_waiters[w.id].zones == ["az-b"])
    check("failed attempt released its 10 GiB", held(rt, "az-a") == 10)

    # Release 10 GiB in az-b by deleting the neighbour (confirmed delete).
    _, nb_attempt, dop, created_new = await rt.store.begin_drill_deletion(nb.id)
    check("neighbour delete started, az-b capacity still held",
          created_new and held(rt, "az-b") == 20)
    # The HTTP DELETE route spawns this watcher; mirror it in-process.
    rt.store.spawn(
        provisioner.watch_bound_deletion(rt, nb.id, nb_attempt.id, dop.id))
    rt.cloud.resolve_delete(dop.id, "deleted")
    await wait_for(lambda: w.status != "waiting_capacity", 5.0, "waiter woken")
    await pump(rt_store_tasks(rt))
    check("waiter resumes with a fresh az-b attempt after delete-confirmed release",
          len(w.attempts) == 2 and w.attempts[1].zone == "az-b"
          and w.attempts[1].reason == "capacity_freed",
          f"attempts={[(a.zone, a.reason) for a in w.attempts]}")
    check("az-b ledger shows the waiter's 10 GiB reservation",
          held(rt, "az-b") == 10, f"held={held(rt, 'az-b')}")
    check("waiter unregistered after resuming",
          w.id not in rt.store._capacity_waiters)

    # Now drive the waiter to a bound volume in az-b, delete it, and have a
    # second waiter resume on the delete-confirmed release.
    rt.cloud.resolve_create(w.attempts[1].create_op_id, "created")
    await wait_for(lambda: w.status == "bound", 5.0, "waiter bound")
    check("az-a holds h's 10 GiB; az-b holds the waiter's 10 GiB",
          held(rt, "az-a") == 10 and held(rt, "az-b") == 10)

    # A permanent 10 GiB occupant keeps az-b full once w is deleted, so the
    # second waiter's target zone has genuinely no room until the delete.
    nb2 = await provisioner.submit_drill(
        rt, DrillCreate(name="neighbour-b2", zones=["az-b"], size_gib=10))
    await pump(rt_store_tasks(rt))
    rt.cloud.resolve_create(nb2.attempts[0].create_op_id, "created")
    await wait_for(lambda: nb2.status == "bound", 5.0, "nb2 bound")
    check("az-b full again (w bound 10 + nb2 bound 10)", held(rt, "az-b") == 20)

    # A second waiter starts in az-a (10 free, exact fit); failing its create
    # parks it on the full, unattempted az-b.
    w2 = await provisioner.submit_drill(
        rt, DrillCreate(name="waiter2", zones=["az-a", "az-b"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("waiter2 starts in az-a", w2.attempts[0].zone == "az-a")
    rt.cloud.resolve_create(w2.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, w2.id)
    check("second waiter parked for az-b while the bound volumes occupy it",
          w2.status == "waiting_capacity"
          and rt.store._capacity_waiters[w2.id].zones == ["az-b"])

    drill, attempt, dop, created_new = await rt.store.begin_drill_deletion(w.id)
    check("bound volume delete started, capacity still held",
          created_new and held(rt, "az-b") == 20)
    rt.store.spawn(
        provisioner.watch_bound_deletion(rt, w.id, attempt.id, dop.id))
    rt.cloud.resolve_delete(dop.id, "deleted")
    await wait_for(lambda: w2.status != "waiting_capacity", 5.0, "w2 woken by delete")
    await pump(rt_store_tasks(rt))
    check("second waiter resumes only after delete confirmed",
          len(w2.attempts) == 2 and w2.attempts[1].zone == "az-b",
          f"attempts={[(a.zone, a.reason) for a in w2.attempts]}")
    check("az-b now holds nb2 (10) + waiter2 (10)", held(rt, "az-b") == 20)

    # Also exercise the create-failed release path: h's pending create in
    # az-a finally fails, returning its last 10 GiB.
    rt.cloud.resolve_create(h.attempts[0].create_op_id, "failed")
    await asyncio.sleep(0.05)
    check("h's confirmed create failure returns the last az-a capacity",
          held(rt, "az-a") == 0, f"held={held(rt, 'az-a')}")


async def test_delete_failure_keeps_capacity() -> None:
    print("\n== T2: delete failure/retry keeps capacity held and does not wake waiters ==")
    rt = build_rt({"az-a": 20, "az-b": 20})
    h = await provisioner.submit_drill(
        rt, DrillCreate(name="holder", zones=["az-a"], size_gib=15))
    rt.cloud.resolve_create(h.attempts[0].create_op_id, "created")
    await wait_for(lambda: h.status == "bound", 5.0, "holder bound")

    # Waiter starts in the free az-b, then fails there and parks on az-a
    # (unattempted, full), where the holder is being deleted.
    w = await provisioner.submit_drill(
        rt, DrillCreate(name="waiter", zones=["az-b", "az-a"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("waiter starts in az-b", w.attempts[0].zone == "az-b")
    rt.cloud.resolve_create(w.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, w.id)
    check("waiter parked on full az-a",
          rt.store._capacity_waiters[w.id].zones == ["az-a"])

    _, attempt, dop, _ = await rt.store.begin_drill_deletion(h.id)
    rt.store.spawn(
        provisioner.watch_bound_deletion(rt, h.id, attempt.id, dop.id))
    rt.cloud.resolve_delete(dop.id, "failed", error="delete 500")
    # Give the retry loop time to observe the failure and schedule a new op.
    await asyncio.sleep(0.25)
    check("capacity stays held while the failed delete is retried",
          held(rt, "az-a") == 15, f"held={held(rt, 'az-a')}")
    check("waiter not woken by the failed delete",
          w.status == "waiting_capacity" and len(w.attempts) == 1)
    check("a new delete operation was issued for the retry",
          len(attempt.delete_op_ids) == 2 and attempt.delete_failures == 1)

    dop2 = rt.cloud.delete_ops[attempt.delete_op_ids[-1]]
    rt.cloud.resolve_delete(dop2.id, "deleted")
    await wait_for(lambda: w.status != "waiting_capacity", 5.0, "waiter woken after retry success")
    await pump(rt_store_tasks(rt))
    check("waiter resumes once the retried delete succeeds",
          len(w.attempts) == 2 and w.attempts[1].zone == "az-a"
          and held(rt, "az-a") == 10)


async def test_eligibility_predicates() -> None:
    print("\n== T3: wake only waiters that can use the freed zone/balance ==")
    rt = build_rt({"az-a": 20, "az-b": 20})

    # Layout before any failure (all creates pending):
    #   small(10,[az-a,az-b]) -> az-a (held 10)
    #   big(12,  [az-b,az-a]) -> az-b (held 12)
    #   hb(12,   [az-b])      -> az-b (held 24? no: 12+12=24 > 20)
    # So use hb(8): az-b held 20. ha(10): az-a held 20.
    small = await provisioner.submit_drill(
        rt, DrillCreate(name="small", zones=["az-a", "az-b"], size_gib=10))
    big = await provisioner.submit_drill(
        rt, DrillCreate(name="big", zones=["az-b", "az-a"], size_gib=12))
    hb = await provisioner.submit_drill(
        rt, DrillCreate(name="hb", zones=["az-b"], size_gib=8))
    ha = await provisioner.submit_drill(
        rt, DrillCreate(name="ha", zones=["az-a"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("initial layout: az-a=20 (small+ha), az-b=20 (big+hb)",
          held(rt, "az-a") == 20 and held(rt, "az-b") == 20,
          f"ledgers={rt.store.ledger_totals()}")

    # When small's az-a create fails, its 10 returns to az-a. Keep az-b
    # blocked for small by ensuring big+hb still hold 20 there (they do,
    # until big itself fails). So fail small FIRST and verify it parks.
    rt.cloud.resolve_create(small.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, small.id)
    check("small parked on az-b (not tried, az-b full)",
          rt.store._capacity_waiters[small.id].zones == ["az-b"]
          and small.status == "waiting_capacity")
    check("az-a now holds only ha (10)", held(rt, "az-a") == 10)

    # big's failure frees its 12 in az-b (hb's 8 remains, 12 free). small
    # needs 10 and 8+10=18 <= 20 -> small legitimately resumes; that is the
    # "resume on create-failed release" path. To keep a parked az-b waiter
    # for the later "does not fit" assertion, submit another waiter whose
    # PVC (14) cannot fit even the 12 GiB balance.
    rt.cloud.resolve_create(big.attempts[0].create_op_id, "failed")
    await wait_for(lambda: small.status != "waiting_capacity", 5.0,
                   "small woken by big's az-b release")
    await pump(rt_store_tasks(rt))
    check("small resumes in az-b once big's 12 GiB is released (8+10<=20)",
          len(small.attempts) == 2 and small.attempts[1].zone == "az-b"
          and small.attempts[1].reason == "capacity_freed")
    check("az-b holds hb 8 + small 10 = 18", held(rt, "az-b") == 18)

    # big itself: az-b tried, az-a has 10 free (ha) < big's 12 -> parked.
    check("big parked on az-a (10 free < 12 needed)",
          big.status == "waiting_capacity"
          and rt.store._capacity_waiters[big.id].zones == ["az-a"])

    # A 14 GiB waiter: starts in free... az-a has 10 free, az-b 2 free — no
    # zone fits at submit. Give it an entry via a fresh temporary zone
    # occupant pattern: submit into az-a while ha still holds 10? 10+14>20.
    # Instead use create-failure parking via the OTHER zone with room freed
    # temporarily: fail ha (big then resumes), submit the 14 GiB drill into
    # the now-empty az-a, re-block az-a behind it.
    rt.cloud.resolve_create(ha.attempts[0].create_op_id, "failed")
    await wait_for(lambda: big.status != "waiting_capacity", 5.0,
                   "big resumes from ha's release")
    await pump(rt_store_tasks(rt))
    check("big resumes in az-a with its 12 GiB PVC",
          len(big.attempts) == 2 and big.attempts[1].zone == "az-a")
    check("az-a holds big 12 (8 free); small's az-b attempt still pending",
          held(rt, "az-a") == 12)

    # An 8 GiB waiter: az-a has 8 free (big holds 12) -> exact fit there;
    # az-b holds 18 (hb 8 + small 10) -> 2 free. After its az-a create fails,
    # az-a is tried and az-b's 2 free cannot fit the 8 GiB PVC -> parks.
    huge = await provisioner.submit_drill(
        rt, DrillCreate(name="huge", zones=["az-a", "az-b"], size_gib=8))
    await pump(rt_store_tasks(rt))
    check("huge starts in az-a (exact 8 GiB fit)",
          huge.attempts[0].zone == "az-a")
    rt.cloud.resolve_create(huge.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, huge.id)
    check("huge (8 GiB) parked on az-b: only 2 free there, az-a tried",
          rt.store._capacity_waiters[huge.id].zones == ["az-b"]
          and huge.status == "waiting_capacity",
          f"zones={rt.store._capacity_waiters.get(huge.id)}")

    # hb's 8 GiB release: az-b then holds only small's 10 (10 free), and
    # huge needs 8 -> 10+8=18 <= 20, so it legitimately resumes.
    rt.cloud.resolve_create(hb.attempts[0].create_op_id, "failed")
    await wait_for(lambda: huge.status != "waiting_capacity", 5.0,
                   "huge woken once az-b can fit 8 GiB")
    await pump(rt_store_tasks(rt))
    check("huge resumes in az-b after hb's release makes room (10+8<=20)",
          len(huge.attempts) == 2 and huge.attempts[1].zone == "az-b")
    check("az-b holds small 10 + huge 8 = 18", held(rt, "az-b") == 18)

    # Strict non-fit check with an explicit partial-balance setup.
    rt2 = build_rt({"az-a": 20, "az-b": 20})
    n1 = await provisioner.submit_drill(
        rt2, DrillCreate(name="n1", zones=["az-a"], size_gib=15))
    n2 = await provisioner.submit_drill(
        rt2, DrillCreate(name="n2", zones=["az-a"], size_gib=5))
    await pump(rt_store_tasks(rt2))
    waiter = await park_after_first_failure_in(rt2, "w", ["az-b", "az-a"], 10)
    check("az-a full (15+5), 10 GiB waiter parked on az-a",
          held(rt2, "az-a") == 20
          and rt2.store._capacity_waiters[waiter.id].zones == ["az-a"])
    rt2.cloud.resolve_create(n2.attempts[0].create_op_id, "failed")
    await asyncio.sleep(0.1)
    check("waiter stays parked when freed balance (5) cannot fit the PVC (10)",
          waiter.status == "waiting_capacity" and len(waiter.attempts) == 1
          and held(rt2, "az-a") == 15)
    rt2.cloud.resolve_create(n1.attempts[0].create_op_id, "failed")
    await wait_for(lambda: waiter.status != "waiting_capacity", 5.0, "waiter eventually woken")
    await pump(rt_store_tasks(rt2))
    check("waiter resumes once enough balance is returned",
          len(waiter.attempts) == 2 and waiter.attempts[1].zone == "az-a")
    check("ledger invariant across every drill/attempt",
          rt2.store.ledger_totals() == {
              z: sum(a.size_gib for d in rt2.store.drills.values()
                     for a in d.attempts
                     if a.capacity_held and a.zone == z)
              for z in rt2.store.zones})


async def park_after_first_failure_in(rt: Runtime, name: str,
                                      zones: list[str], size: int):
    drill = await provisioner.submit_drill(
        rt, DrillCreate(name=name, zones=zones, size_gib=size))
    await pump(rt_store_tasks(rt))
    rt.cloud.resolve_create(drill.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, drill.id)
    return drill


async def test_release_while_entering_wait() -> None:
    print("\n== T4: release exactly while entering the wait is not lost ==")
    rt = build_rt({"az-a": 20, "az-b": 20})
    # az-a full (15 holder); waiter starts in free az-b then fails there and
    # must park on the full az-a.
    holder = await provisioner.submit_drill(
        rt, DrillCreate(name="holder", zones=["az-a"], size_gib=15))
    waiter = await provisioner.submit_drill(
        rt, DrillCreate(name="waiter", zones=["az-b", "az-a"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("waiter starts in az-b", waiter.attempts[0].zone == "az-b")

    # Interleave the az-b failure (which drives the drill into the waiting
    # path) with the az-a release. Both run as coroutines on this loop;
    # whichever order the lock serialises, the waiter must end up resumed.
    async def fail_first_attempt() -> None:
        rt.cloud.resolve_create(waiter.attempts[0].create_op_id, "failed")

    async def release_holder() -> None:
        await asyncio.sleep(0)
        rt.cloud.resolve_create(holder.attempts[0].create_op_id, "failed")

    await asyncio.gather(fail_first_attempt(), release_holder())
    await pump(rt_store_tasks(rt), turns=20)
    check("no release lost under enter-wait/release interleaving: waiter resumes in az-a",
          waiter.status != "waiting_capacity"
          and [a.zone for a in waiter.attempts] == ["az-b", "az-a"],
          f"status={waiter.status} attempts={[a.zone for a in waiter.attempts]}")
    check("reservation made against the real balance (10 of 20 held)",
          held(rt, "az-a") == 10, f"held={held(rt, 'az-a')}")

    # Reverse ordering across many iterations: release first, then the fail
    # that triggers registration. The register-time predicate must catch the
    # already-available room every single time.
    for i in range(20):
        rt_i = build_rt({"az-a": 20, "az-b": 20})
        h_i = await provisioner.submit_drill(
            rt_i, DrillCreate(name=f"h{i}", zones=["az-a"], size_gib=15))
        w_i = await provisioner.submit_drill(
            rt_i, DrillCreate(name=f"w{i}", zones=["az-b", "az-a"], size_gib=10))
        await pump(rt_store_tasks(rt_i))
        rt_i.cloud.resolve_create(h_i.attempts[0].create_op_id, "failed")  # release first
        rt_i.cloud.resolve_create(w_i.attempts[0].create_op_id, "failed")  # enter wait after
        await wait_for(lambda: w_i.status != "waiting_capacity",
                       5.0, f"iter {i} resume")
        await pump(rt_store_tasks(rt_i))
        ok = [a.zone for a in w_i.attempts] == ["az-b", "az-a"]
        if not ok:
            check(f"iteration {i}: release-before-register still resumes", False,
                  f"attempts={[a.zone for a in w_i.attempts]}")
            break
    else:
        check("20/20 release-before-register interleavings resumed without loss", True)


async def test_one_release_many_resumes() -> None:
    print("\n== T5: one release resumes multiple waiters when balance allows ==")
    rt = build_rt({"az-a": 30, "az-b": 30})
    big = await provisioner.submit_drill(
        rt, DrillCreate(name="big-holder", zones=["az-a"], size_gib=30))
    await pump(rt_store_tasks(rt))
    waiters = []
    for i in range(3):
        # Each waiter starts in free az-b, fails there, and parks on the full
        # az-a with a 10 GiB PVC.
        w = await provisioner.submit_drill(
            rt, DrillCreate(name=f"w{i}", zones=["az-b", "az-a"], size_gib=10))
        await pump(rt_store_tasks(rt))
        rt.cloud.resolve_create(w.attempts[0].create_op_id, "failed")
        waiters.append(w)
    for w in waiters:
        await settle_waiting(rt, w.id)
    check("three 10 GiB waiters parked against the full 30 GiB az-a",
          len(rt.store._capacity_waiters) == 3 and held(rt, "az-a") == 30)

    rt.cloud.resolve_create(big.attempts[0].create_op_id, "failed")
    async def all_resumed() -> bool:
        return all(w.status != "waiting_capacity" for w in waiters)
    await wait_for(all_resumed, 5.0, "all three waiters resumed")
    await pump(rt_store_tasks(rt), turns=20)
    states = [(w.status, len(w.attempts), held(rt, "az-a")) for w in waiters]
    check("all three waiters received fresh attempts from the single release",
          all(len(w.attempts) == 2 for w in waiters), str(states))
    check("three 10 GiB reservations exactly refill the 30 GiB zone (no over-allocation)",
          held(rt, "az-a") == 30, f"held={held(rt, 'az-a')}")
    check("no waiters remain registered", not rt.store._capacity_waiters)


async def test_concurrent_new_submission_no_overallocate() -> None:
    print("\n== T6: release racing a brand-new submission never over-allocates ==")
    rt = build_rt({"az-a": 20, "az-b": 20})
    # Two parked 10 GiB waiters on az-a, plus a 10 GiB holder whose release
    # frees exactly enough for ONE of them.
    holder = await provisioner.submit_drill(
        rt, DrillCreate(name="holder", zones=["az-a"], size_gib=10))
    await provisioner.submit_drill(
        rt, DrillCreate(name="neighbour", zones=["az-a"], size_gib=10))
    await pump(rt_store_tasks(rt))
    check("az-a exactly full with two 10 GiB drills", held(rt, "az-a") == 20)

    parked_drills = []
    for i in range(2):
        d = await provisioner.submit_drill(
            rt, DrillCreate(name=f"waiter-{i}",
                            zones=["az-b", "az-a"], size_gib=10))
        await pump(rt_store_tasks(rt))
        rt.cloud.resolve_create(d.attempts[0].create_op_id, "failed")
        parked_drills.append(d)
    for d in parked_drills:
        await settle_waiting(rt, d.id)
    check("two waiters parked on full az-a",
          len(rt.store._capacity_waiters) == 2)

    # A brand-new 10 GiB az-a-only submission races the holder's release.
    # Whichever coroutine wins the store lock first, the ledger cap is
    # enforced inside that lock against the actual balance.
    async def do_release() -> None:
        await asyncio.sleep(0)
        rt.cloud.resolve_create(holder.attempts[0].create_op_id, "failed")

    async def do_submit():
        await asyncio.sleep(0)
        try:
            return await provisioner.submit_drill(
                rt, DrillCreate(name="racer", zones=["az-a"], size_gib=10))
        except Exception as exc:  # CapacityError when it loses the race
            return exc

    results = await asyncio.gather(do_release(), do_submit())
    racer = results[1]
    await pump(rt_store_tasks(rt), turns=30)
    check("ledger never exceeds the 20 GiB cap after the race",
          held(rt, "az-a") <= 20, f"held={held(rt, 'az-a')}")
    check("zone capacity invariant holds for every attempt",
          held(rt, "az-a") == sum(
              a.size_gib for d in rt.store.drills.values()
              for a in d.attempts if a.capacity_held and a.zone == "az-a"),
          f"held={held(rt, 'az-a')}")

    from app.store import CapacityError as _CapErr
    if isinstance(racer, _CapErr):
        check("racer lost the race: clean 409-style CapacityError, waiters own the room",
              held(rt, "az-a") == 20)
        resumed = [d for d in parked_drills if d.status != "waiting_capacity"]
        check("one parked waiter consumed the freed room", len(resumed) == 1,
              f"resumed={len(resumed)}")
    else:
        check("racer won the race and holds exactly 10 GiB",
              racer.attempts[0].zone == "az-a" and held(rt, "az-a") == 20)
        check("both parked waiters remain waiting (room consumed by racer)",
              all(d.status == "waiting_capacity" for d in parked_drills))

    # Exact-fit stress: six parked 10 GiB waiters on a full 30 GiB zone; a
    # single release wakes them all and the lock serialises reservations so
    # exactly three are admitted and none over-allocates.
    rt2 = build_rt({"az-a": 30, "az-b": 30})
    occ = await provisioner.submit_drill(
        rt2, DrillCreate(name="occ", zones=["az-a"], size_gib=30))
    await pump(rt_store_tasks(rt2))
    more = []
    for i in range(6):
        d = await provisioner.submit_drill(
            rt2, DrillCreate(name=f"park-{i}",
                             zones=["az-b", "az-a"], size_gib=10))
        await pump(rt_store_tasks(rt2))
        rt2.cloud.resolve_create(d.attempts[0].create_op_id, "failed")
        more.append(d)
    for d in more:
        await settle_waiting(rt2, d.id)
    check("six waiters parked; az-a exactly full",
          len(rt2.store._capacity_waiters) == 6 and held(rt2, "az-a") == 30)

    rt2.cloud.resolve_create(occ.attempts[0].create_op_id, "failed")
    await asyncio.sleep(0.2)
    await pump(rt_store_tasks(rt2), turns=40)
    resumed = [d for d in more if len(d.attempts) == 2]
    still = [d for d in more if d.status == "waiting_capacity"]
    check("exactly three of six waiters admitted by the single 30 GiB release",
          len(resumed) == 3 and len(still) == 3,
          f"resumed={len(resumed)} waiting={len(still)}")
    check("az-a filled exactly to cap, no over-allocation",
          held(rt2, "az-a") == 30, f"held={held(rt2, 'az-a')}")
    check("the three losers remain registered waiters for a later release",
          len(rt2.store._capacity_waiters) == 3)


async def test_reset_epoch_blocks_old_waiters() -> None:
    print("\n== T7: post-reset releases cannot resume pre-reset waiters ==")
    rt = build_rt({"az-a": 20, "az-b": 20})
    await provisioner.submit_drill(
        rt, DrillCreate(name="holder", zones=["az-a"], size_gib=15))
    old = await provisioner.submit_drill(
        rt, DrillCreate(name="old-waiter", zones=["az-b", "az-a"], size_gib=10))
    await pump(rt_store_tasks(rt))
    rt.cloud.resolve_create(old.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, old.id)
    old_epoch = rt.store._epoch
    old_waiter = rt.store._capacity_waiters[old.id]

    await rt.store.reset()
    check("reset bumps the epoch and clears waiter registry",
          rt.store._epoch == old_epoch + 1 and not rt.store._capacity_waiters
          and not rt.store.drills)

    # New generation fills and releases the zone; nothing references the old
    # waiter, and its stale event must not be set by the new release.
    new_holder = await provisioner.submit_drill(
        rt, DrillCreate(name="new-holder", zones=["az-a"], size_gib=15))
    await pump(rt_store_tasks(rt))
    rt.cloud.resolve_create(new_holder.attempts[0].create_op_id, "failed")
    await asyncio.sleep(0.05)
    check("old-generation waiter event stays untouched after reset",
          not old_waiter.event.is_set())
    check("old drill record is gone", old.id not in rt.store.drills)


async def test_no_timed_reselection() -> None:
    print("\n== T8: parked waiters perform no timed zone re-selection ==")
    rt = build_rt({"az-a": 20, "az-b": 20})
    await provisioner.submit_drill(
        rt, DrillCreate(name="holder", zones=["az-a"], size_gib=15))
    waiter = await provisioner.submit_drill(
        rt, DrillCreate(name="waiter", zones=["az-b", "az-a"], size_gib=10))
    await pump(rt_store_tasks(rt))
    rt.cloud.resolve_create(waiter.attempts[0].create_op_id, "failed")
    await settle_waiting(rt, waiter.id)

    calls = {"n": 0}
    original = rt.store.start_failover

    async def counting_failover(drill_id: str, reason: str):
        calls["n"] += 1
        return await original(drill_id, reason=reason)

    rt.store.start_failover = counting_failover  # type: ignore[method-assign]
    baseline = calls["n"]
    # Wait well beyond any former poll interval without releasing anything.
    await asyncio.sleep(0.6)
    check("zero start_failover calls while parked with no capacity release",
          calls["n"] == baseline, f"calls={calls['n']} baseline={baseline}")
    check("drill still waiting_capacity and holds only its first attempt",
          waiter.status == "waiting_capacity" and len(waiter.attempts) == 1)
    rt.store.start_failover = original  # type: ignore[method-assign]


def rt_store_tasks(rt: Runtime):
    # Small helper kept for readability; pump only needs the loop.
    return []


async def amain() -> int:
    await test_resume_on_create_failed_and_deleted()
    await test_delete_failure_keeps_capacity()
    await test_eligibility_predicates()
    await test_release_while_entering_wait()
    await test_one_release_many_resumes()
    await test_concurrent_new_submission_no_overallocate()
    await test_reset_epoch_blocks_old_waiters()
    await test_no_timed_reselection()

    passed = sum(1 for _, ok, _ in RESULTS if ok)
    failed = len(RESULTS) - passed
    print(f"\n{'=' * 64}\nCAPACITY-EVENT TEST RESULT: {passed} passed, {failed} failed "
          f"({len(RESULTS)} checks)")
    if failed:
        for name, ok, detail in RESULTS:
            if not ok:
                print(f"  - {name} {('-- ' + detail) if detail else ''}")
        return 1
    print("ALL CAPACITY-EVENT CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(amain()))
