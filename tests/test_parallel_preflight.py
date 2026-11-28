import threading
from types import SimpleNamespace
from unittest.mock import Mock
import pytest
from fangde.broker import ApiTrading
from fangde.diagnostics import command_context


def test_sell_observes_both_fresh_sources_and_preserves_correlation():
    obj=ApiTrading.__new__(ApiTrading)
    gate=threading.Barrier(2, timeout=3)
    observed=[]
    def positions(name):
        assert name=="positions";gate.wait();observed.append(command_context.get())
        return {"products":[{"exchange":"US","symbol":"ABC","qty":"10","avail_sell_qty":"10"}]}
    def orders():
        gate.wait();observed.append(command_context.get())
        return [{"counter_id":"ST/US/ABC","action":"2","status":"NewStatus","quantity":"8","executed_qty":"0","order_id_str":"oid"}]
    obj._read=positions;obj._orders=orders
    token=command_context.set("same-command")
    try:
        with pytest.raises(ValueError,match="Sell exceeds available"):
            obj._guard_sell("ST/US/ABC",3)
    finally:
        command_context.reset(token)
    assert sorted(observed)==["same-command","same-command"]


def test_failing_read_pair_propagates_failure_before_any_write():
    obj=ApiTrading.__new__(ApiTrading)
    def fail():raise RuntimeError("unavailable")
    for first,second in ((fail,lambda:2),(lambda:1,fail)):
        with pytest.raises(RuntimeError,match="unavailable"):
            obj._read_pair(first,second)
