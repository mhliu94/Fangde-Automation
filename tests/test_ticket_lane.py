import threading
from decimal import Decimal

import pytest
from fangde.ticket_lane import TicketLane, AlreadyCancelling, claim_managed_cancel


def test_capacity_and_reservations_survive_late_observations_and_reopen(tmp_path):
    lane = TicketLane(tmp_path / "tickets.db", "A", lambda key:None, capacity=2)
    lane.register("one","ticket1","TEST","SELL",10,"2")
    lane.register("two","ticket2","TEST","BUY",3,"5")
    assert lane.reservations("SELL","TEST") == {"ticket1":(Decimal(10),Decimal(2))}
    assert sum(q*p for q,p in lane.reservations("BUY").values()) == 15
    waiting = threading.Event()
    acquired = threading.Event()
    def third():
        waiting.set()
        lane.await_capacity()
        acquired.set()
    thread = threading.Thread(target=third)
    thread.start()
    assert waiting.wait(1)
    assert not acquired.wait(.03)
    observed = {"account_id":"A","order_id":"ticket1","side":"SELL","symbol":"TEST",
                "quantity":10,"filled_quantity":7,"status":"CANCELED"}
    lane.observe([dict(observed,account_id="WRONG")])
    assert len(lane.pending()) == 2
    lane.observe([observed])
    # A stale working observation from an earlier in-flight read cannot
    # resurrect an order already confirmed terminal by the order stream.
    lane.finish("one",terminal=False,filled=2)
    assert acquired.wait(1)
    thread.join()
    assert not lane.reservations("SELL","TEST")
    lane.block_ticket("ticket2")
    with pytest.raises(RuntimeError,match="unresolved"):
        lane.check_writable()
    lane.close()
    reopened=TicketLane(tmp_path/"tickets.db","A",lambda key:None)
    assert reopened.pending()[0]["state"]=="blocked"
    with pytest.raises(RuntimeError,match="reconciliation"):
        reopened.await_capacity()
    reopened.finish("two",terminal=True,filled=1)
    assert not reopened.pending()
    reopened.close()


def test_managed_cancel_claim_is_unique_across_instances(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    path=tmp_path/"tickets.db"
    lane=TicketLane(path,"A",lambda key:None)
    lane.register("cmd","broker-id","ABC","BUY",2,"15")
    def attempt():
        try:claim_managed_cancel(path,"A","broker-id")
        except AlreadyCancelling:return False
        return True
    with ThreadPoolExecutor(max_workers=3) as workers:
        assert sum(workers.map(lambda _:attempt(), range(3)))==1
    lane.close()


def test_ticket_timer_waits_off_intake_and_duplicate_handoff_is_coalesced(tmp_path):
    entered, release, next_ticket = threading.Event(), threading.Event(), threading.Event()
    calls = []

    def settle(key):
        calls.append(key)
        if key == "first":
            entered.set()
            assert release.wait(5)
        else:
            next_ticket.set()
        lane.finish(key, terminal=True, filled=0)

    lane = TicketLane(tmp_path / "tickets.db", "A", settle)
    try:
        lane.register("first", "one", "TEST", "SELL", 2, "2")
        lane.submit("first")
        assert entered.wait(2)
        lane.submit("first")
        lane.await_capacity()
        lane.register("second", "two", "TEST", "SELL", 2, "2")
        lane.submit("second")
        assert next_ticket.wait(2)
    finally:
        release.set()
        lane.close()
    assert calls == ["first", "second"]
    assert lane.pending() == []

def test_default_ten_slots_are_shared_across_symbols(tmp_path):
    started = threading.Barrier(11, timeout=5)
    release_first = threading.Event()
    release_rest = threading.Event()
    admitted = threading.Event()

    def settle(key):
        started.wait()
        gate = release_first if key == "0" else release_rest
        assert gate.wait(5)
        lane.finish(key, terminal=True, filled=0)

    lane = TicketLane(tmp_path / "tickets.db", "A", settle)
    assert lane.capacity == 10

    def eleventh():
        lane.await_capacity()
        admitted.set()

    waiter = threading.Thread(target=eleventh)
    try:
        for i in range(10):
            lane.await_capacity()
            lane.register(str(i), f"ticket-{i}", "ABC" if i % 2 else "XYZ", "BUY", 2, "5")
            lane.submit(str(i))
        started.wait()
        assert len(lane.reservations("BUY")) == 10
        waiter.start()
        assert not admitted.wait(.05)
        release_first.set()
        assert admitted.wait(2)
        assert len(lane.pending()) == 9
    finally:
        release_first.set()
        release_rest.set()
        if waiter.ident is not None:
            waiter.join(timeout=2)
        lane.close()
    assert not lane.pending()
