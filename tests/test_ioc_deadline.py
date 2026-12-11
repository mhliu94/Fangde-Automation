"""Test the ticket clock through the broker workflow and durable journal."""
import json
import time

import pytest
from . import test_api_trading as fixtures
from fangde.workflows import OrderJournal


@pytest.mark.parametrize("delay_ms", [None, 0, 4000, 4637, 6000])
@pytest.mark.parametrize("detail_seconds", [0.35, 1.7])
def test_submit_and_status_latency_use_the_same_ticket_deadline(monkeypatch, detail_seconds, delay_ms):
    from fangde.runner import command_plan
    command = {"type": "LIMIT_ORDER_IOC", "symbol": "BIYA", "side": "BUY",
               "qty_shares": 2, "limit_price": "2.28"}
    if delay_ms is not None:
        command["ioc_cancel_after_ms"] = delay_ms
    seconds = 1 if delay_ms is None else delay_ms / 1000
    harness = fixtures.TradingTests()
    harness.setUp()
    api = harness.trading
    api.journal.ioc_wait_seconds = 1
    clock = [1_800_000_000.0]
    known = []
    cancel = []
    def advance(seconds):
        clock[0] += seconds
    orig_write = harness.broker.write
    orig_detail = api._detail
    def write(operation, body, *, before_send):
        if operation == "submit":
            advance(2.4)
            result = orig_write(operation, body, before_send=before_send)
            known.append(clock[0])
            return result
        def mark():
            before_send()
            cancel.append(clock[0])
        return orig_write(operation, body, before_send=mark)
    def detail(identifier):
        advance(detail_seconds)
        return orig_detail(identifier)
    try:
        monkeypatch.setattr(time, "time", lambda: clock[0])
        monkeypatch.setattr(time, "monotonic", lambda: clock[0])
        monkeypatch.setattr(api, "_detail", detail)
        monkeypatch.setattr(harness.broker, "write", write)
        api.sleeper = advance
        api.limit_order(**command_plan(command).arguments)
        stored = api.journal.read("test-command")
        assert stored["ticket_known_at"] == known[0]
        assert stored["ioc_cancel_due_at"] == known[0] + seconds
        assert len(cancel) == 1
        assert cancel[0] - known[0] == pytest.approx(max(seconds, detail_seconds), abs=1e-5)
    finally:
        harness.doCleanups()


def test_late_verified_id_starts_once_and_survives_reopen(tmp_path, monkeypatch):
    clock = [100.]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    journal = OrderJournal(tmp_path, "A")
    record = {"account":"A", "command_id":"c", "intent":{"kill":True}, "phase":"dispatched", "sent_at":50.}
    journal.save("c", record)
    assert "ioc_cancel_due_at" not in record
    clock[0] = 130.
    record.update(phase="accepted", order_id="123")
    journal.save("c", record)
    assert record["ioc_cancel_due_at"] == 131.
    clock[0] = 150.
    restored = OrderJournal(tmp_path, "A").read("c")
    journal.save("c", restored)
    assert restored["ioc_cancel_due_at"] == 131.
    # For old journals the last pre-upgrade write already establishes the ID.
    restored.pop("ticket_known_at")
    restored.pop("ioc_cancel_due_at")
    journal.path("c").write_text(json.dumps({**restored, "updated_at":135.}))
    assert journal.read("c")["ioc_cancel_due_at"] == 136.


def test_operator_verified_ioc_gets_a_new_clock_after_unnumbered_acceptance(monkeypatch):
    harness = fixtures.TradingTests()
    harness.setUp()
    api = harness.trading
    api.journal.ioc_wait_seconds = 1
    clock = [1_800_000_000.]
    def advance(seconds):
        clock[0] += seconds
    try:
        monkeypatch.setattr(time, "time", lambda: clock[0])
        monkeypatch.setattr(time, "monotonic", lambda: clock[0])
        api.sleeper = advance
        original = harness.broker.write
        awaiting_visibility = {}
        def write(operation, body, *, before_send):
            result = original(operation, body, before_send=before_send)
            if operation == "submit":
                ticket = result["order_id_str"]
                awaiting_visibility[ticket] = harness.broker.orders.pop(ticket)
                raise fixtures.AcceptedWithoutOrderNumber("Accepted without an order number")
            return result
        monkeypatch.setattr(harness.broker, "write", write)
        with pytest.raises(fixtures.OrderUncertain):
            api.limit_order("BIYA", "2.28", "2", "Buy", kill=True)
        assert "ioc_cancel_due_at" not in api.journal.read("test-command")
        assert not harness.writes("withdraw")
        advance(40)
        harness.broker.orders.update(awaiting_visibility)
        linked = api.reconcile_order("test-command", "9007199254740993123")
        stored = api.journal.read("test-command")
        assert stored["ticket_known_at"] == 1_800_000_040.
        assert stored["cancel_sent_at"] == stored["ticket_known_at"] + 1
        assert linked["resubmitted"] is False
        assert len(harness.writes("submit")) == len(harness.writes("withdraw")) == 1
    finally:
        harness.doCleanups()

@pytest.mark.parametrize("delay", [True, -1, 0.5, "5000", None, 300001])
def test_invalid_ioc_duration_is_rejected_before_submission(delay):
    from fangde.runner import command_plan
    with pytest.raises(ValueError, match="IOC cancellation delay"):
        command_plan({"type": "LIMIT_ORDER_IOC", "symbol": "BIYA", "side": "BUY",
                      "qty_shares": 2, "limit_price": "2.28", "ioc_cancel_after_ms": delay})
