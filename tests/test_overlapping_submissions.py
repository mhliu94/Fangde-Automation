"""Exercise the live intake's durable handoff with the production order workflow."""
import threading
from unittest.mock import Mock

import pytest
from . import test_api_trading as fixtures
from fangde.diagnostics import command_context


def test_passive_authorization_is_prepared_once_in_final_second(monkeypatch):
    case = fixtures.TradingTests()
    case.setUp()
    api, broker = case.trading, case.broker
    clock, events = [0.0], []
    api.sleeper = lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    broker.prepare_cancel = lambda ticket: events.append(("prepare", clock[0]))
    original = broker.write

    def write(name, *args, **kwargs):
        events.append((name, clock[0]))
        return original(name, *args, **kwargs)

    broker.write = write
    monkeypatch.setattr(type(api.journal), "ioc_remaining", lambda *_: max(0, 5 - clock[0]))
    api.start_ticket_lane()
    try:
        api.limit_order("BIYA", "2.28", "2", "Buy", kill=True, ioc_cancel_after_ms=5000)
    finally:
        api.stop_ticket_lane()
        case.doCleanups()
    assert events == [("submit", 0), ("prepare", 4), ("withdraw", 5)]


@pytest.mark.parametrize("side", ["Buy","Sell"])
def test_second_order_cannot_spend_the_first_unconfirmed_reservation(side):
    case=fixtures.TradingTests();case.setUp()
    api=case.trading;br=case.broker
    original=br.read
    reached=threading.Event();proceed=threading.Event()
    def read(name,params=None):
        if name=="order_detail":
            reached.set()
            assert proceed.wait(5)
        out=original(name,params)
        data=out.payload.get("data",{})
        if name=="orders":
            data["list"]=[]
        if name=="positions":
            data["products"][0].update(qty="3",avail_sell_qty="3")
            data["cash"][0].update(amt="6",avail_amt="6")
        if name=="cash" and "cash_balance" in data:
            data["cash_balance"]=[{"currency":"USD","balance":"6"}]
        return out
    br.read=read;api.journal.ioc_wait_seconds=0
    api.start_ticket_lane()
    try:
        first=api.limit_order("BIYA","2.28","2",side,kill=True)
        assert first["completion_pending"] and reached.wait(2)
        token=command_context.set("another")
        try:
            with pytest.raises(ValueError,match="available|exceeds"):
                api.limit_order("BIYA","2.28","2",side,kill=True)
        finally:command_context.reset(token)
        assert len(case.writes("submit"))==1
    finally:
        proceed.set();api.stop_ticket_lane();case.doCleanups()


def test_upgrade_reserves_existing_working_limit_at_the_submitted_tick():
    from decimal import Decimal
    case = fixtures.TradingTests()
    case.setUp()
    api = case.trading
    try:
        result = api.limit_order("BIYA","2.281","2","Buy")
        api.start_ticket_lane()
        assert api.ticket_lane.reservations("BUY")[result["orderId"]] == (2, Decimal("2.29"))
        assert not api.ticket_lane.pending()
    finally:
        api.stop_ticket_lane()
        case.doCleanups()


def test_restart_finishes_the_exact_handoff_only_once():
    case=fixtures.TradingTests();case.setUp()
    api=case.trading;br=case.broker;api.journal.ioc_wait_seconds=0
    api.start_ticket_lane()
    api.ticket_lane.submit=Mock()  # Crash between the durable handoff and worker scheduling.
    try:
        receipt=api.limit_order("BIYA","2.28","2","Buy",kill=True)
        assert api.journal.read("test-command")["order_id"]==receipt["orderId"]
        api.stop_ticket_lane()
        api.recover_pending()
        api.start_ticket_lane();api.stop_ticket_lane()
        assert api.journal.read("test-command")["phase"]=="finished"
        assert len(case.writes("submit"))==len(case.writes("withdraw"))==1
    finally:
        api.stop_ticket_lane();case.doCleanups()


def test_timer_does_not_reserve_fangde_write_priority_during_hold():
    from contextlib import contextmanager
    case = fixtures.TradingTests()
    case.setUp()
    api = case.trading
    waiting, release, priority = threading.Event(), threading.Event(), threading.Event()

    @contextmanager
    def prioritize(ticket):
        priority.set()
        try:
            yield
        finally:
            priority.clear()

    def hold(seconds):
        if seconds > 0:
            waiting.set()
            assert release.wait(5)

    api.sleeper = hold
    case.broker.prepare_cancel = lambda ticket: None
    case.broker.prioritize_cancel = prioritize
    api.start_ticket_lane()
    try:
        receipt = api.limit_order("BIYA", "2.28", "2", "Buy", kill=True, ioc_cancel_after_ms=5000)
        assert receipt["completion_pending"] and waiting.wait(2)
        assert not priority.is_set()
        assert not case.writes("withdraw")
    finally:
        release.set()
        api.stop_ticket_lane()
        case.doCleanups()
    assert len(case.writes("withdraw")) == 1
