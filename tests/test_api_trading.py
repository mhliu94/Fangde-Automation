"""Stateful offline Fangde double: no test connects to the real broker."""
import copy
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from fangde.api import AcceptedWithoutOrderNumber, ApiResult, ApiError, TransportError, AuthenticationRequired
from fangde.api_trading import ApiTrading, OrderUncertain
from fangde.broker import normalize_order, market_session
from fangde.config import Settings, DEFAULTS
from fangde.diagnostics import command_context


def broker_order(identifier='9007199254740993123', **extra):
    return {'order_id_str':identifier, 'counter_id':'ST/US/BIYA', 'action':1,
            'order_type':'LO', 'price':'2.28', 'submitted_at':str(int(time.time())-1),
            'time_in_force':0, 'currency':'USD', 'quantity':'2', 'executed_qty':'0',
            'executed_price':'0', 'status':'NewStatus', **extra}


def raw_order(**extra):
    return {'order_no':'9007199254740993123', 'exchange':'US', 'symbol':'BIYA',
        'asset_type':'Stock', 'bs_flag':'B', 'order_type':'PL', 'qty':'2', 'price':'2.28',
        'exec_qty':'0','exec_price':'0','order_status':'2','order_status_desc':'已报',
        'enable_cancel':'1', 'create_time':'2026-10-27 08:11:00',
        'local_create_time':'2026-10-26 20:11:00','local_timezone':'美东', **extra}


class Broker:
    def __init__(self):
        self.calls=[]
        self.orders={}
        self.fail_submit=False
        self.cancel_final='6'
        self.fill_on_cancel=False
        self.partial=False
        self.history=[]
        self.positions={'products':[{'exchange':'US','asset_type':'Stock','symbol':'BIYA',
            'qty':'10','avail_sell_qty':'8','avg_cost':'2','last_price':'2.3',
            'market_value':'23','today_pl':'1','today_pl_percent':'4.55'}],
            'cash':[{'ccy':'USD','amt':'123.45','avail_amt':'83.45','hold_amt':'40','cash_withdraw':'20'}]}

    def read(self, name, params=None):
        self.calls.append(('read',name,copy.deepcopy(params)))
        if name=='settings':
            data={'FDHongKong':{'order_type':[{'exchange':'US','types':[{'code':'M'},{'code':'PL'}]}],
                              'duration_type':[{'exchange':'US','types':[{'code':'DayOrder'}]}]}}
        elif name=='security': data={'exchange':'US','symbol':params['symbol']}
        elif name=='positions': data=self.positions
        elif name=='orders': data={'list':list(self.orders.values())}
        elif name=='order_detail': data=self.orders[params['order_no']]
        elif name=='order_history': data=self.history[int(params['page'])-1]
        else: raise AssertionError(name)
        return ApiResult(name,200,0,1,'0',{'data':copy.deepcopy(data)})

    def write(self, name, body, *, before_send):
        before_send()
        self.calls.append(('write',name,copy.deepcopy(body)))
        if name=='submit':
            row=raw_order(symbol=body['counter_id'].split('/')[-1],
                bs_flag='B' if body['action']=='1' else 'S', qty=body['quantity'],
                order_type='PL' if body['order_type']=='LO' else 'M',price=body.get('price','2.3'))
            # A second real placement has a different ticket. Reusing the first
            # one would turn this into an order-identity conflict test.
            while row["order_no"] in self.orders:
                row["order_no"] = str(int(row["order_no"]) + 1)
            if self.partial: row.update(order_status='7',order_status_desc='部分成交',exec_qty='1',exec_price='2.28')
            self.orders[row['order_no']]=row
            if self.fail_submit: raise TransportError('simulated timeout after acceptance')
            return {'order_id_str':row['order_no']}
        row=self.orders[body['order_id']]
        if self.fill_on_cancel:
            row.update(order_status='8',order_status_desc='全部成交',exec_qty=row['qty'],exec_price=row['price'])
        elif self.cancel_final:
            row.update(order_status=self.cancel_final,order_status_desc='已撤单' if self.cancel_final=='6' else '部成部撤',enable_cancel='0')
        return {}


class TradingTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory(); self.addCleanup(temp.cleanup)
        root=Path(temp.name)
        data=copy.deepcopy(DEFAULTS)
        data['fangde']['accountId']='TEST'
        data['api'].update(orderActionDelaySeconds=0,fokWaitSeconds=0,cancelPollDelaysSeconds=[0,0])
        self.settings=Settings(data,root/'config.json',root)
        self.broker=Broker()
        self.books=SimpleNamespace(price=lambda *args:SimpleNamespace(price='2.29',details=lambda:{}))
        self.trading=ApiTrading(self.settings,client=self.broker,price_books=self.books,sleeper=lambda _:None)
        token=command_context.set('test-command');self.addCleanup(command_context.reset,token)

    def writes(self,name): return [x for x in self.broker.calls if x[:2]==('write',name)]

    def test_exact_cancel_plan_never_falls_back_to_cancel_all(self):
        from fangde.runner import command_plan
        plan = command_plan({"type": "CANCEL_ORDER", "order_id": "11"})
        self.assertEqual(plan.arguments, {"identifier": "11"})
        for identifier in (None, "", " 11", True, 11):
            with self.subTest(identifier=identifier), self.assertRaises(ValueError):
                command_plan({"type": "CANCEL_ORDER", "order_id": identifier})

    def test_cash_uses_usd_available_after_holds(self):
        result = self.trading.query(include_orders=False)
        self.assertEqual(result["cash"]["balances"], [{"currency":"USD","balance":"83.45"}])

    def test_preview_does_not_submit(self):
        result=self.trading.limit_order('BIYA','2.28','2','buy',dry_run=True)
        self.assertFalse(result['submitted']);self.assertEqual(self.writes('submit'),[])

    def test_sub_dollar_limit_and_ioc_preserve_the_requested_price(self):
        for side, price, kill in (("Buy", "0.1238", False), ("Sell", "0.0099", True)):
            with self.subTest(side=side, price=price):
                key = f"sub-dollar-{side}"
                token = command_context.set(key)
                try:
                    result = self.trading.limit_order("BIYA", price, "2", side, kill=kill)
                finally:
                    command_context.reset(token)
                self.assertTrue(result["submitted"])
                self.assertEqual(self.writes("submit")[-1][2]["price"], price)
                self.assertEqual(self.trading.journal.read(key)["request"]["price"], price)

    def test_sub_dollar_extended_market_and_off_tick_prices(self):
        self.books.price = lambda *args: SimpleNamespace(price="0.0099", details=lambda: {})
        with patch("fangde.broker.market_session", return_value="premarket"):
            planned = self.trading.market_order("BIYA", "2", "Sell", no_submit=True)
        self.assertEqual(planned["ticket"]["price"], "0.0099")
        for price in ("0.12385", "0.00001"):
            with self.subTest(price=price), self.assertRaisesRegex(ValueError, r"multiple of \$0\.0001"):
                self.trading.limit_order("BIYA", price, "2", "Buy")
        self.assertEqual(self.writes("submit"), [])

    def test_submission_ack_is_new_not_filled_and_replay_is_deduplicated(self):
        first=self.trading.limit_order('BIYA','2.28','2','Buy')
        second=self.trading.limit_order('BIYA','2.28','2','Buy')
        self.assertEqual(first['status'],'NewStatus')
        self.assertEqual(first['filledQty'],'0')
        self.assertTrue(second['deduplicated']);self.assertEqual(len(self.writes('submit')),1)

    def test_same_command_id_with_different_intent_rejected(self):
        self.trading.limit_order('BIYA','2.28','2','Buy')
        with self.assertRaises(ValueError): self.trading.limit_order('BIYA','2.28','3','Buy')
        self.assertEqual(len(self.writes('submit')),1)

    def test_authentication_failure_stops_workflow_and_does_not_leave_ambiguous_ticket(self):
        def rejected(name,body,*,before_send):
            before_send()
            raise AuthenticationRequired('Trading authorization rejected',scope='trade',api_code=1102,
                                         http_status=200,endpoint='/trade/index/orderActionAdd')
        self.broker.write=rejected
        with self.assertRaises(AuthenticationRequired):self.trading.limit_order('BIYA','2.28','2','Buy')
        record=self.trading.journal.read('test-command')
        self.assertEqual(record['phase'],'rejected')
        self.assertEqual(record['authentication_error']['api_code'],1102)
        self.assertEqual(record['authentication_error']['scope'],'trade')
        with self.assertRaisesRegex(ValueError,'previously rejected'):
            self.trading.limit_order('BIYA','2.28','2','Buy')

    def accept_without_number(self, *, duplicate=False, clock_offset=0, missing_time=False, filled=False):
        from zoneinfo import ZoneInfo
        original = self.broker.write

        def submit(name, body, *, before_send):
            ack = original(name, body, before_send=before_send)
            if name != "submit":
                return ack
            row = self.broker.orders[ack["order_id_str"]]
            created = datetime.fromtimestamp(time.time() + clock_offset, ZoneInfo("America/New_York"))
            row["local_create_time"] = created.strftime("%Y-%m-%d %H:%M:%S")
            if missing_time:
                row.update(local_create_time="invalid", create_time="", updated_time="invalid")
            if filled:
                row.update(order_status="8", order_status_desc="全部成交", exec_qty=row["qty"], exec_price=row["price"])
            if duplicate:
                self.broker.orders["other"] = dict(row, order_no="other")
            raise AcceptedWithoutOrderNumber("Successful submission omitted order_no.")
        self.broker.write = submit

    def test_accepted_unnumbered_sell_links_exact_detail_and_replay_does_not_resubmit(self):
        self.accept_without_number()
        self.broker.orders["existing"] = raw_order(order_no="existing", bs_flag="S", qty="2", price="2.28")
        result = self.trading.limit_order("BIYA", "2.28", "2", "Sell")
        self.assertEqual(result["orderId"], "9007199254740993123")
        self.assertEqual(self.trading.journal.read("test-command")["correlation"], "confirmed_submit_window")
        self.assertTrue(self.trading.limit_order("BIYA", "2.28", "2", "Sell")["deduplicated"])
        self.assertEqual(len(self.writes("submit")), 1)

    def test_early_broker_clock_links_unique_sell_and_reports_later_cancel(self):
        from fangde.order_status import OrderStatusPublisher
        self.accept_without_number(clock_offset=-2)
        with self.assertLogs("fangde", level="ERROR") as logs:
            result = self.trading.limit_order("BIYA", "2.28", "2", "Sell")
        ticket = result["orderId"]
        self.assertTrue(any("timestamp mismatch" in line and ticket in line and "test-command" in line
                            for line in logs.output))
        self.assertEqual(self.trading.journal.read("test-command")["correlation"], "confirmed_order_terms")
        self.trading.cancel_order(ticket)
        receipt = OrderStatusPublisher(self.settings)._read(ticket)
        terminal = receipt["queued"][-1]
        self.assertEqual((terminal["status"], terminal["command_id"]), ("CANCELED", "test-command"))
        self.assertEqual(terminal["created_at"], receipt["pending"]["created_at"])
        self.assertEqual(len(self.writes("submit")), 1)

    def test_bad_clocks_recover_unlinked_buy_on_restart_without_resubmitting(self):
        from fangde.order_status import OrderStatusPublisher
        self.accept_without_number(missing_time=True)
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Buy")
        restarted = ApiTrading(self.settings, client=self.broker, price_books=self.books)
        with self.assertLogs("fangde", level="ERROR"):
            self.assertEqual(restarted.recover_pending()["recovered"], 1)
            restarted.poll_order_status()
        record = restarted.journal.read("test-command")
        report = OrderStatusPublisher(self.settings)._read(record["order_id"])["pending"]
        self.assertEqual(report["command_id"], "test-command")
        self.assertEqual(report["created_at"], datetime.fromtimestamp(record["sent_at"], timezone.utc).isoformat())
        self.assertEqual(len(self.writes("submit")), 1)

    def test_one_matching_timestamp_cannot_disambiguate_duplicate_ioc_tickets(self):
        self.accept_without_number(duplicate=True)
        original = self.trading._orders

        def different_clocks():
            rows = original()
            if rows:
                rows[-1]["submitted_at"] = "2026-01-01T00:00:00+00:00"
            return rows

        with patch.object(self.trading, "_orders", side_effect=different_clocks), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertFalse(self.writes("withdraw"))

    def test_clock_skew_cannot_override_conflicting_exact_ticket_detail(self):
        self.accept_without_number(clock_offset=90)
        original = self.trading._detail
        with patch.object(self.trading, "_detail", side_effect=lambda t: dict(original(t), price="2.29")), \
                self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertFalse(self.writes("withdraw"))

    def test_detail_clock_differs_from_already_reported_list_time(self):
        from fangde.order_status import OrderStatusPublisher
        self.accept_without_number()
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell")
        self.trading.poll_order_status()
        original = self.trading._detail
        with patch.object(self.trading, "_detail", side_effect=lambda t: dict(
                original(t), submitted_at="2026-01-01T00:00:00+00:00")), self.assertLogs("fangde", level="ERROR"):
            self.trading.recover_pending()
        receipt = OrderStatusPublisher(self.settings)._read("9007199254740993123")
        linked = receipt["queued"][-1]
        self.assertEqual(linked["command_id"], "test-command")
        self.assertEqual(linked["created_at"], receipt["pending"]["created_at"])

    def test_two_new_orders_do_not_release_an_unnumbered_sell(self):
        self.accept_without_number(duplicate=True)
        with self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell")
        with self.assertRaises(OrderUncertain):
            self.trading.recover_pending()
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertEqual(len(self.writes("submit")), 1)

    def test_unnumbered_ioc_buy_recovers_its_later_fill_after_restart(self):
        from fangde.order_status import OrderStatusPublisher
        self.accept_without_number()
        self.broker.orders["existing"] = raw_order(order_no="existing", bs_flag="B", qty="2", price="2.28")
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Buy", kill=True)
        record = self.trading.journal.read("test-command")
        self.assertEqual(record["phase"], "accepted_without_id")
        self.assertEqual(record["before_order_ids"], ["existing"])
        self.assertNotIn("order_id", record)
        ticket = "9007199254740993123"
        self.broker.orders[ticket].update(order_status="8", order_status_desc="全部成交", exec_qty="2", exec_price="2.28")
        restarted = ApiTrading(self.settings, client=self.broker, price_books=self.books)
        self.assertEqual(restarted.recover_pending()["recovered"], 1)
        report = OrderStatusPublisher(self.settings)._read(ticket)["pending"]
        self.assertEqual((report["command_id"], report["status"], report["filled_quantity"]), ("test-command", "FILLED", 2))
        self.assertEqual(restarted.journal.read("test-command")["phase"], "finished")
        self.assertEqual(restarted.recover_pending()["recovered"], 0)
        self.assertEqual(len(self.writes("submit")), 1)
        self.assertFalse(self.writes("withdraw"))

    def test_unnumbered_ordinary_buy_requires_one_new_matching_order(self):
        self.accept_without_number(duplicate=True)
        with self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Buy")
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertEqual(len(self.writes("submit")), 1)

    def test_filled_unnumbered_ioc_sell_is_linked_without_cancel_or_resubmit(self):
        self.accept_without_number(filled=True)
        result = self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        self.assertEqual((result["orderId"], result["status"], result["filledQty"]),
                         ("9007199254740993123", "FilledStatus", "2"))
        record = self.trading.journal.read("test-command")
        self.assertEqual((record["phase"], record["correlation"]), ("finished", "confirmed_submit_window"))
        self.assertTrue(self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)["deduplicated"])
        self.assertEqual(len(self.writes("submit")), 1)
        self.assertEqual(self.writes("withdraw"), [])

    def test_unnumbered_ioc_sell_recovers_terminal_partial_fill_without_cancel(self):
        self.accept_without_number()
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        ticket = "9007199254740993123"
        self.broker.orders[ticket].update(order_status="5", order_status_desc="部成部撤", exec_qty="1", exec_price="2.28")
        self.trading.recover_pending()
        result = self.trading.journal.read("test-command")["result"]
        self.assertEqual((result["orderId"], result["status"], result["filledQty"]), (ticket, "PartialWithdrawal", "1"))
        self.assertFalse(self.writes("withdraw"))

    def test_unnumbered_partial_ioc_sell_withdraws_only_its_remaining_shares(self):
        self.accept_without_number()
        self.broker.partial = True
        self.broker.cancel_final = "5"
        existing = "other-ticket"
        self.broker.orders[existing] = raw_order(order_no=existing, bs_flag="S", qty="1")
        result = self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        self.assertEqual((result["status"], result["filledQty"]), ("PartialWithdrawal", "1"))
        self.assertEqual(self.writes("withdraw")[0][2]["order_id"], result["orderId"])
        self.assertEqual(self.broker.orders[existing]["order_status"], "2")
        self.assertTrue(self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)["deduplicated"])
        self.assertEqual((len(self.writes("submit")), len(self.writes("withdraw"))), (1, 1))

    def test_unnumbered_ioc_buy_cancels_working_ticket(self):
        self.accept_without_number()
        result = self.trading.limit_order("BIYA", "2.28", "2", "Buy", kill=True)
        self.assertEqual(result["status"], "CanceledStatus")
        self.assertEqual(self.writes("withdraw")[0][2]["order_id"], result["orderId"])

    def test_recovery_cancels_a_working_ioc_that_appeared_after_the_first_lookup(self):
        self.accept_without_number()
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        restarted = ApiTrading(self.settings, client=self.broker, price_books=self.books, sleeper=lambda _: None)
        self.assertEqual(restarted.recover_pending()["recovered"], 1)
        record = restarted.journal.read("test-command")
        self.assertEqual(record["result"]["status"], "CanceledStatus")
        self.assertIn("ioc_cancel_due_at", record)
        self.assertEqual(restarted.recover_pending()["recovered"], 0)
        self.assertEqual((len(self.writes("submit")), len(self.writes("withdraw"))), (1, 1))

    def test_ambiguous_unnumbered_ioc_never_withdraws_either_ticket(self):
        self.accept_without_number(duplicate=True)
        with self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        with self.assertRaises(OrderUncertain):
            self.trading.recover_pending()
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertEqual((len(self.writes("submit")), len(self.writes("withdraw"))), (1, 0))

    def test_lookalike_strategy_detail_does_not_authorize_ioc_cancellation(self):
        self.accept_without_number()
        detail = self.trading._detail
        with patch.object(self.trading, "_detail", side_effect=lambda ticket: dict(detail(ticket), is_strategy=True)):
            with self.assertRaises(OrderUncertain):
                self.trading.limit_order("BIYA", "2.28", "2", "Sell", kill=True)
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertFalse(self.writes("withdraw"))

    def test_operator_reconciliation_matches_intent_without_resubmitting(self):
        self.broker.fail_submit=True
        with self.assertRaises(OrderUncertain):self.trading.limit_order('BIYA','2.28','2','Buy')
        result=self.trading.reconcile_order('test-command','9007199254740993123')
        self.assertFalse(result['resubmitted'])
        self.assertEqual(self.trading.recover_pending()['recovered'],1)
        self.assertEqual(len(self.writes('submit')),1)

    def test_fok_and_separate_cancel_share_ambiguous_cancellation(self):
        self.broker.cancel_final=None
        with self.assertRaises(OrderUncertain):self.trading.limit_order('BIYA','2.28','2','Buy',kill=True)
        with self.assertRaises(OrderUncertain):self.trading.cancel_order('9007199254740993123')
        self.assertEqual(len(self.writes('withdraw')),1)

    def test_lost_ack_blocks_replay_and_other_submissions(self):
        self.broker.fail_submit=True
        for _ in range(2):
            with self.assertRaises(OrderUncertain):self.trading.limit_order('BIYA','2.28','2','Buy')
        token=command_context.set('different')
        try:
            with self.assertRaises(OrderUncertain):self.trading.limit_order('BIYA','2.28','2','Buy')
        finally:command_context.reset(token)
        self.assertEqual(len(self.writes('submit')),1)

    def test_partial_fok_cancels_remainder_but_reports_existing_fill(self):
        self.broker.partial=True;self.broker.cancel_final='5'
        result=self.trading.limit_order('BIYA','2.28','2','Buy',kill=True)
        self.assertEqual((result['status'],result['filledQty']),('PartialWithdrawal','1'))
        self.assertEqual(len(self.writes('withdraw')),1)

    def test_fill_race_is_reported_filled_not_canceled(self):
        self.broker.fill_on_cancel=True
        result=self.trading.limit_order('BIYA','2.28','2','Buy',kill=True)
        self.assertEqual((result['status'],result['filledQty']),('FilledStatus','2'))

    def test_unconfirmed_cancel_is_not_repeated(self):
        row=raw_order();self.broker.orders[row['order_no']]=row
        self.broker.cancel_final=None
        for _ in range(2):
            with self.assertRaises(OrderUncertain):self.trading.cancel_order(row['order_no'])
        self.assertEqual(len(self.writes('withdraw')),1)

    def test_terminal_cancel_is_noop(self):
        row=raw_order(order_status='8',order_status_desc='全部成交',exec_qty='2')
        self.broker.orders[row['order_no']]=row
        result=self.trading.cancel_order(row['order_no'])
        self.assertFalse(result['canceled']);self.assertEqual(self.writes('withdraw'),[])

    def test_non_cancelable_does_not_send(self):
        row=raw_order(enable_cancel='0');self.broker.orders[row['order_no']]=row
        with self.assertRaises(OrderUncertain):self.trading.cancel_order(row['order_no'])
        self.assertEqual(self.writes('withdraw'),[])

    def test_sell_availability_prevents_shorting(self):
        with self.assertRaises(ValueError):self.trading.limit_order('BIYA','2.28','9','Sell')
        self.assertEqual(self.writes('submit'),[])

    def test_untriggered_pdd_strategy_does_not_block_premarket_sell(self):
        self.broker.positions['products'][0].update(symbol='PDD',qty='20',avail_sell_qty='20')
        self.broker.orders['strategy-pdd']=raw_order(order_no='strategy-pdd',symbol='PDD',
            bs_flag='S',qty='20',order_type='3',is_strategy='1',order_status='0',order_status_desc='待触发')
        with patch('fangde.broker.market_session',return_value='premarket'), self.assertLogs('fangde') as logs:
            result=self.trading.market_order('PDD','2','Sell')
        self.assertTrue(result['submitted'])
        self.assertEqual(result['pricing']['tradingSession'],'premarket')
        self.assertEqual(self.writes('submit')[0][2]['force_only_rth'],'2')
        self.assertEqual(self.writes('withdraw'),[])
        self.assertIn('"awaitingTrigger":"20"','\n'.join(logs.output))

    def test_untriggered_strategy_still_respects_broker_reservations(self):
        self.broker.positions['products'][0].update(qty='20',avail_sell_qty='0')
        self.broker.orders['strategy']=raw_order(order_no='strategy',bs_flag='S',qty='20',
            order_type='3',is_strategy='1',order_status='0',order_status_desc='待触发')
        with self.assertRaisesRegex(ValueError,'broker_available=0'):
            self.trading.limit_order('BIYA','2.28','2','Sell')
        self.assertEqual(self.writes('submit'),[])

    def test_normal_unreported_sell_is_still_reserved(self):
        self.broker.positions['products'][0].update(qty='20',avail_sell_qty='20')
        self.broker.orders['normal']=raw_order(order_no='normal',bs_flag='S',qty='20',
            order_type='PL',order_status='0',order_status_desc='未报')
        with self.assertRaisesRegex(ValueError,'pending_submitted=20'):
            self.trading.limit_order('BIYA','2.28','2','Sell')
        self.assertEqual(self.writes('submit'),[])

    def test_submitted_sell_reserves_shares_alongside_dormant_strategy(self):
        self.broker.positions['products'][0].update(qty='20',avail_sell_qty='20')
        self.broker.orders['strategy']=raw_order(order_no='strategy',bs_flag='S',qty='20',
            order_type='3',is_strategy='1',order_status='0',order_status_desc='待觸發')
        self.broker.orders['normal']=raw_order(order_no='normal',bs_flag='S',qty='20',exec_qty='1',
            order_status='7',order_status_desc='部分成交')
        with self.assertRaisesRegex(ValueError,'pending_submitted=19'):
            self.trading.limit_order('BIYA','2.28','2','Sell')
        self.assertEqual(self.writes('submit'),[])

    def test_strategy_with_fills_or_unknown_status_cannot_bypass_share_check(self):
        self.broker.positions['products'][0].update(qty='20',avail_sell_qty='20')
        for description in ('待触发','部分成交','unknown'):
            with self.subTest(description=description):
                self.broker.orders['strategy']=raw_order(order_no='strategy',bs_flag='S',qty='20',exec_qty='1',
                    order_type='3',is_strategy='1',order_status='7',order_status_desc=description)
                with self.assertRaises(ValueError):self.trading.limit_order('BIYA','2.28','2','Sell')
        self.assertEqual(self.writes('submit'),[])

    def test_fractional_quantity_rejected(self):
        with self.assertRaises(ValueError):self.trading.limit_order('BIYA','2.28','1.5','Buy')
        self.assertEqual(self.writes('submit'),[])

    def test_regular_market_and_extended_market_conversion(self):
        for session,expected in [('regular','MO'),('premarket','LO'),('afterhours','LO')]:
            with patch('fangde.broker.market_session',return_value=session):
                result=self.trading.market_order('BIYA','2','Buy',dry_run=True)
            self.assertEqual(result['ticket']['order_type'],expected)
            self.assertEqual(result['ticket']['_reference_price'],'2.29')

    def test_stale_book_blocks_submission(self):
        self.books.price=lambda *args:(_ for _ in ()).throw(ValueError('stale book'))
        with self.assertRaises(ValueError):self.trading.limit_order('BIYA','2.28','2','Buy')
        self.assertEqual(self.writes('submit'),[])

    def test_holdings_and_order_snapshot_mapping(self):
        row=raw_order();self.broker.orders[row['order_no']]=row
        result=self.trading.query()
        self.assertEqual(result['positions'][0]['cost'],'2')
        self.assertEqual(result['orders'][0]['status'],'NEW')
        self.assertEqual(result['orderStatusErrors'],0)

    def test_strategy_status_does_not_use_normal_order_enum(self):
        self.assertEqual(normalize_order(raw_order(order_type='3',order_status='3',order_status_desc='已撤单'),self.settings)['status'],'CanceledStatus')
        self.assertTrue(normalize_order(raw_order(order_type='3',order_status='3',order_status_desc='unrecognized'),self.settings)['status'].startswith('UNKNOWN'))
        self.assertEqual(normalize_order(raw_order(order_type='3',order_status='0',order_status_desc='待触发'),self.settings)['status'],'NotReported')

    def test_broker_timezone_matches_local_timestamp(self):
        first=normalize_order(raw_order(),self.settings)['submitted_at']
        second=normalize_order(raw_order(local_create_time=''),self.settings)['submitted_at']
        self.assertEqual(first,second);self.assertEqual(first,'2026-10-27T00:11:00+00:00')

    def test_overnight_unnumbered_fill_uses_history_and_detail_without_touching_todays_lookalike(self):
        self.accept_without_number(filled=True, clock_offset=-1)
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Buy", kill=True)
        original = next(iter(self.broker.orders.values()))
        self.broker.history = [{"list":[original], "page_info":{"page":1, "page_sum":1}}]
        self.broker.orders["today"] = raw_order(order_no="today")
        with patch("fangde.workflows.time.time", return_value=time.time()+86400):
            self.assertEqual(self.trading.recover_pending()["recovered"], 1)
        record = self.trading.journal.read("test-command")
        self.assertEqual(record["order_id"], original["order_no"])
        self.assertEqual(record["correlation"], "confirmed_history")
        self.assertEqual(record["result"]["filledQty"], "2")
        self.assertFalse(self.writes("withdraw"))
        self.assertEqual(len(self.writes("submit")), 1)

    def test_overnight_candidate_requires_compatible_terminal_detail(self):
        self.accept_without_number()
        with patch.object(self.trading, "_accepted_limit_candidate", return_value=None), self.assertRaises(OrderUncertain):
            self.trading.limit_order("BIYA", "2.28", "2", "Buy", kill=True)
        row = next(iter(self.broker.orders.values()))
        self.broker.history = [{"list":[row], "page_info":{"page":1, "page_sum":1}}]
        with patch("fangde.workflows.time.time", return_value=time.time()+86400), self.assertRaises(OrderUncertain):
            self.trading.recover_pending()
        self.assertNotIn("order_id", self.trading.journal.read("test-command"))
        self.assertFalse(self.writes("withdraw"))
        self.assertEqual(len(self.writes("submit")), 1)

    def test_history_reads_all_pages_and_rejects_duplicates(self):
        self.broker.history=[{'list':[raw_order(order_no=str(n))], 'page_info':{'page':str(n),'page_sum':'2'}} for n in (1,2)]
        self.assertEqual(len(self.trading.history_orders('2026-10-01','2026-10-26')['orders']),2)
        self.broker.history[1]['list'][0]['order_no']='1'
        with self.assertRaises(ValueError):self.trading.history_orders('2026-10-01','2026-10-26')

    def test_calendar_holiday_dst_earlyclose_and_overnight(self):
        for stamp in ('2026-07-03T15:00:00+00:00','2026-10-27T00:01:00+00:00'):
            with self.assertRaises(ValueError):market_session(datetime.fromisoformat(stamp))
        self.assertEqual(market_session(datetime.fromisoformat('2026-10-26T13:31:00+00:00')),'regular')
        self.assertEqual(market_session(datetime.fromisoformat('2026-11-02T14:31:00+00:00')),'regular')
        self.assertEqual(market_session(datetime.fromisoformat('2026-11-27T18:01:00+00:00')),'afterhours')
