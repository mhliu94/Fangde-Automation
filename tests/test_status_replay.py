"""The read-only control message may never enter placement or cancellation."""

from datetime import datetime, timedelta, timezone
from threading import Event
from unittest.mock import Mock

from fangde.status_replay import StatusReplay


def query(**kwargs):
    return {
        "type": "REPLAY_ORDER_STATUS",
        "account_id": "A",
        "target_command_id": "c1",
        "ts": datetime.now(timezone.utc).isoformat(),
        **kwargs,
    }


def event(**kwargs):
    return {
        "schema_version": 1,
        "account_id": "A",
        "command_id": "c1",
        "order_id": "t1",
        "sequence": 3,
        "status": "CANCELED",
        "filled_quantity": 7,
        **kwargs,
    }


def test_status_request_is_fail_closed_and_not_a_trading_command():
    lookup, send = Mock(), Mock()
    replay = StatusReplay("A", lookup, send)
    assert not replay.accept(query(type="LIMIT_ORDER"))
    for payload in (
        query(account_id="B"),
        query(target_command_id=""),
        query(target_order_id=None),
        query(ts="bad"),
        query(ts=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()),
        query(side="BUY"),
        query(order_id="t1"),
        query(command_id="c1"),
        query(target_order_id=1),
    ):
        assert replay.accept(payload)
    replay.close()
    lookup.assert_not_called()
    send.assert_not_called()


def test_slow_lookup_cannot_queue_work_or_resend_a_financial_command():
    entered, finish, sent = Event(), Event(), []

    def lookup(command, ticket):
        entered.set()
        finish.wait(3)
        return event()

    replay = StatusReplay("A", lookup, sent.append)
    assert replay.accept(query(target_order_id="t1"))
    assert entered.wait(2)
    for _ in range(30):
        assert replay.accept(query())
    finish.set()
    replay.close()
    assert sent == [event()]


def test_silence_or_conflicting_identity_cannot_become_terminal_evidence():
    send = Mock()
    for saved in (
        None,
        event(command_id="other"),
        event(account_id="B"),
        event(order_id="t2"),
        event(sequence=-1),
    ):
        replay = StatusReplay("A", Mock(return_value=saved), send)
        replay.accept(query(target_order_id="t1"))
        replay.close()
    send.assert_not_called()


def test_recovery_pass_continues_after_unknown_and_never_recreates_a_missing_write():
    import pytest
    from fangde.api_trading import OrderUncertain
    from tests.test_api_trading import TradingTests

    case = TradingTests()
    case.setUp()
    try:
        api = case.trading
        command = dict(symbol="BIYA", quantity="2", side="Buy", price="2.28", kill=False)
        with pytest.raises(OrderUncertain, match="lost the dispatched"):
            api._order(**command, recovery=True)
        assert not case.writes("submit")
        api.journal.records = lambda: iter(
            [
                dict(command_id=key, intent=command, sent_at=100, phase="ambiguous")
                for key in ("first", "second")
            ]
        )
        api._order = Mock(side_effect=[OrderUncertain("still unknown"), {"ok": True}])
        with pytest.raises(OrderUncertain, match="still unknown"):
            api.recover_pending()
        assert api._order.call_count == 2
        assert all(call.kwargs.get("recovery") for call in api._order.call_args_list)
    finally:
        case.doCleanups()
