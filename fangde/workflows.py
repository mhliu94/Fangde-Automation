"""Direct order workflows. Financial requests are never retried blindly."""
from __future__ import annotations

from datetime import datetime, timezone
from contextlib import nullcontext
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import copy
import hashlib
import json
import logging
from pathlib import Path
import time
import uuid
from zoneinfo import ZoneInfo

from .api import AcceptedWithoutOrderNumber, ApiError, SessionError, TransportError, AuthenticationRequired, TradingApiClient, save_session
from .diagnostics import command_context, command_source_context, logged_workflow, workflow_attempt, workflow_retry, workflow_step
from .lock import EmulatorLock
from .orders import OrderAutomation
from .ticket_lane import AlreadyCancelling, TicketLane, check_submission_window, claim_managed_cancel

LOG = logging.getLogger("fangde")
TERMINAL = {"FilledStatus", "CanceledStatus", "PartialWithdrawal", "RejectedStatus", "ExpiredStatus"}
ACTIVE = {"NotReported", "ReplacedNotReported", "ProtectedNotReported", "VarietiesNotReported",
          "WaitToNew", "NewStatus", "WaitToReplace", "PendingReplaceStatus", "ReplacedStatus",
          "PartialFilledStatus", "WaitToCancel", "PendingCancelStatus"}


class OrderUncertain(RuntimeError):
    def __init__(self, message, *, submitted=False):
        self.submitted = submitted
        super().__init__(message)


class OrderFailed(RuntimeError):
    """A submitted order has a confirmed terminal failure at the broker."""
    def __init__(self, status):
        self.status = status
        self.submitted = True
        super().__init__(f"Broker order ended with {status}.")


def decimal(value, name="number") -> Decimal:
    try:
        number = Decimal(str(value))
        if not number.is_finite():
            raise InvalidOperation
        return number
    except (ValueError, InvalidOperation):
        raise ValueError(f"API returned an invalid {name}.") from None


def order_id(order: dict) -> str:
    value = order.get("order_id_str") or order.get("id")
    if not isinstance(value, str) or not value or len(value) > 100 or any(ord(c) < 33 or ord(c) > 126 for c in value):
        raise ValueError("API response has no exact order ID.")
    return value




class OrderJournal:
    """Durable per-command intent, acknowledgment and outcome, under a shared lock."""
    def __init__(self, directory: Path, account: str, ioc_wait_seconds=1):
        self.directory = directory
        self.account = account
        self.ioc_wait_seconds = ioc_wait_seconds
        self._ioc_clock = None
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)

    def path(self, key: str) -> Path:
        digest = hashlib.sha256((self.account + "\0" + key).encode()).hexdigest()
        return self.directory / (digest + ".json")

    def read(self, key: str):
        path = self.path(key)
        if not path.exists():
            return None
        try:
            record = json.loads(path.read_text())
            if not isinstance(record, dict) or record.get("account") != self.account or record.get("command_id") != key:
                raise ValueError
            # Existing journals already timestamp the write that stored the ID.
            # An unnumbered acceptance is never evidence of a known ticket.
            if record.get("order_id") and record.get("intent", {}).get("kill") and "ioc_cancel_due_at" not in record:
                self._stamp_ioc(record, record.get("updated_at") or path.stat().st_mtime)
            return record
        except (ValueError, OSError):
            raise OrderUncertain("Order journal is unreadable; inspect it before trading.") from None

    def _stamp_ioc(self, record, known_at):
        record["ticket_known_at"] = known_at
        # Missing on pre-upgrade intents. An explicit zero is an immediate IOC.
        delay = record["intent"].get("ioc_cancel_after_ms")
        seconds = self.ioc_wait_seconds if delay is None else delay / 1000
        record["ioc_cancel_due_at"] = known_at + seconds

    def ioc_remaining(self, record):
        due = record.get("ioc_cancel_due_at")
        if due is None:
            return 0
        key = (record["command_id"], record["order_id"], due)
        if self._ioc_clock is None or self._ioc_clock[0] != key:
            interval = due - record["ticket_known_at"]
            remaining = min(interval, max(0, due - time.time()))
            self._ioc_clock = key, time.monotonic() + remaining
        return max(0, self._ioc_clock[1] - time.monotonic())

    def save(self, key: str, record: dict):
        now = time.time()
        if record.get("order_id") and record.get("intent", {}).get("kill") and "ioc_cancel_due_at" not in record:
            self._stamp_ioc(record, now)
            self.ioc_remaining(record)
        record["updated_at"] = now
        save_session(self.path(key), record)

    def records(self):
        for path in sorted(self.directory.glob("*.json")):
            try:
                record = json.loads(path.read_text())
                if not isinstance(record, dict):
                    raise ValueError
            except (ValueError, OSError):
                raise OrderUncertain("Order journal is unreadable; inspect it before trading.") from None
            if record.get("account") == self.account:
                yield record


class WorkflowBase:
    def __init__(self, settings, *, client=None, price_books=None, sleeper=time.sleep):
        from .price_books import KafkaPriceBooks
        self.settings = settings
        self.client = client or TradingApiClient.from_settings(settings)
        self.price_books = price_books or KafkaPriceBooks(settings)
        self.sleeper = sleeper
        self.directory = settings.work_dir / "api"
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.journal = OrderJournal(self.directory / "orders", str(settings.require("fangde.accountId")),
                                    float(settings.get("api.fokWaitSeconds", 1)))
        self.on_order_observed = None

    def _observe_order(self, row, command_id=None):
        # Persist a confirmed state before returning from the workflow. The
        # reporting worker can send it immediately, even while cancellation waits.
        from .order_status import OrderStatusPublisher, order_snapshot
        snapshot = order_snapshot(row, self.settings, observed_at=datetime.now(timezone.utc),
                                  command_id=command_id)
        OrderStatusPublisher(self.settings).stage([snapshot])
        if self.on_order_observed:
            self.on_order_observed()

    def start_ticket_lane(self, on_failure=None):
        if isinstance(self.client, TradingApiClient):
            self.client.start_preconnect()
        self.ticket_lane = TicketLane(self.directory / "ticket-work.sqlite3", self.journal.account, self._settle_ticket,
                                      on_failure=on_failure,blocked_error=OrderUncertain)
        # An accepted ticket or a pending cancellation can survive the runner.
        from .order_status import OrderStatusPublisher
        publisher = OrderStatusPublisher(self.settings)
        for record in self.journal.records():
            result = record.get("result") or {}
            ticket = record.get("order_id")
            if not ticket or result.get("status") not in ACTIVE:
                continue
            owner = self.ticket_lane.owner(ticket)
            if owner and owner[1] == "done":
                continue
            if owner is None:
                intent = record["intent"]
                self.ticket_lane.register(record["command_id"], ticket, intent["symbol"], intent["side"].upper(),
                                          intent["quantity"], record["request"].get("price"), resting_fill=result["filledQty"])
            report = publisher._read(ticket)
            latest = (report.get("queued") or [report.get("pending") or report.get("published")])[-1]
            if latest:
                self.ticket_lane.observe([latest])
        for item in self.ticket_lane.pending():
            self.ticket_lane.submit(item["command"])

    def stop_ticket_lane(self):
        lane = getattr(self, "ticket_lane", None)
        if lane is not None:
            lane.close()
            self.ticket_lane = None
            if isinstance(self.client, TradingApiClient):
                self.client.close_preconnect()

    def _settle_ticket(self, key):
        worker = copy.copy(self)
        worker.journal = OrderJournal(self.journal.directory, self.journal.account, self.journal.ioc_wait_seconds)
        token = command_context.set(key)
        try:
            with worker._completion_lock(key):
                record = worker.journal.read(key)
                if not record or not record.get("order_id") or not record.get("sent_at"):
                    raise OrderUncertain("Follow-up has no verified original ticket")
                if record.get("result"):
                    result = record["result"]
                elif record["phase"] == "rejected":
                    self.ticket_lane.finish(key, terminal=True, filled=record.get("confirmed_fill", "0"))
                    return
                else:
                    result = worker._finish_order(record, key, bool(record["intent"].get("kill")))
                self.ticket_lane.finish(key, terminal=result["status"] in TERMINAL, filled=result["filledQty"])
        except OrderFailed:
            record = worker.journal.read(key)
            self.ticket_lane.finish(key, terminal=True, filled=record.get("confirmed_fill", "0"))
        finally:
            command_context.reset(token)

    def _completion_lock(self, key):
        name = self.journal.path(key).with_suffix(".lock").name
        return EmulatorLock(self.directory / "ticket-locks" / name, float(self.settings.get("automation.lockTimeoutSeconds", 300)))

    def _handoff(self, record, key):
        ticket = record["order_id"]
        intent = record["intent"]
        self.ticket_lane.register(key, ticket, intent["symbol"], intent["side"].upper(),
                                  intent["quantity"], record["request"].get("price"))
        record["phase"] = "managed"
        self.journal.save(key, record)
        self.ticket_lane.submit(key)
        return {"ok":True, "submitted":True, "orderId":ticket, "completion_pending":True, "kill":intent["kill"]}

    def _lock(self):
        return EmulatorLock(self.directory / "operation.lock", float(self.settings.get("automation.lockTimeoutSeconds", 300)))

    def _order_action_delay(self):
        # Hold the operation lock while waiting so concurrent commands accumulate
        # their own delays. Read current ticket/account data only after the wait.
        delay = float(self.settings.get("api.orderActionDelaySeconds", 0))
        workflow_step("order_action_delay", delaySeconds=delay)
        self.sleeper(delay)

    def _read(self, endpoint, params=None):
        attempts = int(self.settings.get("api.readAttempts", 2))
        for attempt in range(1, attempts + 1):
            try:
                return self.client.read(endpoint, params).payload["data"]
            except (TransportError, ApiError) as error:
                if attempt == attempts or (isinstance(error, ApiError) and error.result.http_status < 500):
                    raise
                workflow_retry(error)
                workflow_attempt(attempt + 1)
                workflow_step("read_" + endpoint)
                self.sleeper(float(self.settings.get("api.readRetryDelaySeconds", 0.25)))
        raise AssertionError("unreachable")







    def _guard_submission(self):
        lane = getattr(self, "ticket_lane", None)
        managed = {(row["command"],row["ticket"]) for row in lane.pending() if row["state"]=="active"} if lane else set()
        if any(row.get("sent_at") and row.get("phase") not in {"finished", "rejected"}
               and not (row.get("phase")=="managed" and (row.get("command_id"),row.get("order_id")) in managed)
               for row in self.journal.records()):
            raise OrderUncertain("A previous submission is unresolved; reconcile the order journal before placing another order.")



    @staticmethod
    def _matches_ticket(row, request):
        return (row.get("counter_id") == request["counter_id"] and str(row.get("action")) == request["action"]
                and decimal(row["quantity"]) == decimal(request["quantity"])
                and row.get("order_type") == request["order_type"]
                and (request["order_type"] != "LO" or decimal(row["price"]) == decimal(request["price"])))

    def _accepted_limit_candidate(self, record):
        # The before/after difference identifies new orders independently of
        # the broker's clock. Never use a timestamp to break a tie.
        if (record.get("phase") != "accepted_without_id" or "before_order_ids" not in record
                or record["request"]["order_type"] != "LO"):
            return None
        existing = set(record["before_order_ids"])
        eastern = ZoneInfo("America/New_York")
        sent = record["sent_at"]
        day = datetime.fromtimestamp(sent, eastern).date()
        rolled = day < datetime.fromtimestamp(time.time(), eastern).date()
        if rolled:
            # Today's list may now contain an unrelated, otherwise identical
            # order. Consult the acceptance dates, never today's list alone.
            ack = record.get("acknowledged_at")
            if not isinstance(ack, (int, float)) or not 0 <= ack - sent <= 5:
                return None
            end = datetime.fromtimestamp(ack, eastern).date()
            orders = self._history_pages(day.isoformat(), end.isoformat())["orders"]
        else:
            orders = self._orders()
        candidates = [row for row in orders
                      if row["counter_id"] == record["request"]["counter_id"] and order_id(row) not in existing]
        if len(candidates) != 1 or not self._matches_ticket(candidates[0], record["request"]):
            return None
        identifier = order_id(candidates[0])
        if any(r.get("intent") and r.get("order_id") == identifier for r in self.journal.records()):
            return None
        return dict(candidates[0], history_candidate=rolled)

    def _reconcile(self, record, key):
        workflow_step("reconcile_submission")
        identifier = record.get("order_id")
        candidate = None
        if not identifier:
            candidate = self._accepted_limit_candidate(record)
            if candidate is None:
                raise OrderUncertain("No unambiguous broker order number; reconcile manually. No request was resent.",
                                     submitted=bool(record.get("sent_at")))
            identifier = order_id(candidate)
        row = self._detail(identifier)
        if (not self._matches_ticket(row, record["request"])
                or (candidate and (candidate.get("is_strategy") or row.get("is_strategy")))):
            raise OrderUncertain("Acknowledged order does not match the intended ticket.", submitted=True)
        if candidate:
            sent, ack = record["sent_at"], record.get("acknowledged_at")
            listed, detail = candidate.get("submitted_at"), row.get("submitted_at")
            time_matches = (listed and listed == detail and isinstance(ack, (int, float))
                            and 0 <= ack - sent <= 5 and int(sent) <= datetime.fromisoformat(listed).timestamp() <= ack)
            if candidate.get("history_candidate"):
                # A historical match is strictly read-only. Require agreeing
                # final details and a creation time in the submission window.
                # Allow the one-second broker clock skew seen in live reports.
                if not (listed and listed == detail and int(sent)-1 <= datetime.fromisoformat(listed).timestamp() <= ack+1
                        and row["status"] in TERMINAL and row["status"] == candidate["status"]
                        and decimal(row["executed_qty"]) == decimal(candidate["executed_qty"])):
                    raise OrderUncertain("Prior-day receipt has no unique verified terminal ticket.", submitted=True)
            if not time_matches:
                LOG.error("Fangde order timestamp mismatch on verified order command_id=%s order_id=%s "
                          "sent_at=%s acknowledged_at=%s listed=%s detail=%s",
                          key, identifier, sent, ack, listed, detail)
            record.update(order_id=identifier, phase="accepted",
                          correlation="confirmed_history" if candidate.get("history_candidate") else
                          "confirmed_submit_window" if time_matches else "confirmed_order_terms")
            self.journal.save(key, record)
        elif record["intent"].get("kill") and "ioc_cancel_due_at" not in record:
            # An operator-supplied ID has just passed independent ticket
            # verification. Persist that instant before staging the observation.
            record["phase"] = "accepted"
            self.journal.save(key, record)
        if not row.get("submitted_at"):
            listed = candidate.get("submitted_at") if candidate else None
            row = dict(row, submitted_at=listed or datetime.fromtimestamp(record["sent_at"], timezone.utc).isoformat())
        self._observe_order(row, key)
        return row

    def _wait_ioc_deadline(self, record):
        remaining = self.journal.ioc_remaining(record)
        if remaining > 0:
            self.sleeper(remaining)

    def _cancel_one(self, identifier, record, key, *, verified_row=None, cancel_check=None, prepare_late=None):
        workflow_step("confirm_cancel", orderId=identifier)
        row = verified_row if verified_row is not None else self._detail(identifier)
        if verified_row is not None and row["status"] not in TERMINAL and not row.get("cancelable"):
            self._wait_ioc_deadline(record)
            row = self._detail(identifier)
        self._observe_order(row, key if record.get("intent") else None)
        if row["status"] in TERMINAL:
            return row
        cancellation_sent = record.get("cancel_sent_at") or any(
            prior.get("order_id") == identifier and prior.get("cancel_sent_at") for prior in self.journal.records())
        if not cancellation_sent:
            if not row.get("cancelable"):
                raise OrderUncertain("Broker has not marked this order cancelable; no cancellation sent.")
            body = {"order_id": identifier, "order_id_str": identifier}
            # Sleep outside both the financial session lock and the priority
            # queue. A future deadline must not hold up unrelated placements.
            if prepare_late is not None:
                # Authorization lasts two seconds. With a passive hold, use
                # the last second of the existing wait to prepare this ticket.
                remaining = self.journal.ioc_remaining(record)
                if remaining > 1:
                    self.sleeper(remaining - 1)
                cancel_check = prepare_late(identifier)
            self._wait_ioc_deadline(record)
            def sent():
                claim_managed_cancel(self.directory / "ticket-work.sqlite3", self.journal.account, identifier)
                record["cancel_sent_at"] = time.time()
                self.journal.save(key, record)
            try:
                check = getattr(self.client,"prepare_login_check",None) if getattr(self,"ticket_lane",None) else None
                options = {}
                if cancel_check is not None:
                    options["cancel_check"] = cancel_check
                elif check is not None:
                    options["login_check"] = check()
                prioritize = getattr(self.client, "prioritize_cancel", None) if getattr(self, "ticket_lane", None) else None
                with prioritize(identifier) if prioritize else nullcontext():
                    self.client.write("withdraw", body, before_send=sent, **options)
            except AlreadyCancelling:
                pass
            except (ApiError, SessionError):
                lane = getattr(self, "ticket_lane", None)
                if lane is not None and record.get("cancel_sent_at"):
                    lane.block_ticket(identifier)
                workflow_retry("Cancel response was not confirmed; checking its order status")
        # A cancel acknowledgment is not a terminal status. Never treat absence of a
        # Cancel button or a timeout as successful cancellation.
        for delay in self.settings.get("api.cancelPollDelaysSeconds", [0, 1, 1, 2]):
            if delay:
                self.sleeper(delay)
            row = self._detail(identifier)
            self._observe_order(row, key if record.get("intent") else None)
            if row["status"] in TERMINAL:
                return row
        raise OrderUncertain("Cancellation is still unconfirmed; no additional cancel was sent.", submitted=bool(record.get("request")))

    def _order(self, symbol, quantity, side, price=None, *, kill=False, ioc_cancel_after_ms=None, dry_run=False, no_submit=False, recovery=False):
        symbol = OrderAutomation.normalize_symbol(symbol)
        side = OrderAutomation.normalize_side(side)
        quantity = OrderAutomation.positive_number(quantity, "quantity")
        price = OrderAutomation.positive_number(price, "price") if price is not None else None
        intent = {"symbol": symbol, "side": side, "quantity": quantity, "price": price, "kill": kill}
        if ioc_cancel_after_ms is not None:
            if not kill or type(ioc_cancel_after_ms) is not int or not 0 <= ioc_cancel_after_ms <= 300_000:
                raise ValueError("IOC cancellation delay must be an integer from 0 to 300000 ms")
            intent["ioc_cancel_after_ms"] = ioc_cancel_after_ms
        fingerprint = hashlib.sha256(json.dumps(intent, sort_keys=True).encode()).hexdigest()
        key = command_context.get() or "cli:" + uuid.uuid4().hex
        with self._lock():
            workflow_attempt(1)
            if dry_run or no_submit:
                workflow_step("prepare_ticket")
                body, pricing, _ = self._prepare(symbol, quantity, side, price)
                return {"ok": True, "dryRun": dry_run, "submitted": False, "kill": kill,
                        "ticket": {k: v for k, v in body.items() if k != "card_ids"}, "pricing": pricing}
            self._order_action_delay()
            record = self.journal.read(key)
            if recovery and (not record or not record.get("sent_at") or record.get("phase") == "prepared"):
                raise OrderUncertain("Recovery lost the dispatched journal record. No request was sent.", submitted=True)
            if record:
                if record.get("fingerprint") != fingerprint:
                    raise ValueError("Command ID was already used for a different order.")
                if record.get("result"):
                    return {**record["result"], "deduplicated": True}
                if record["phase"] == "rejected":
                    raise ValueError("This command was previously rejected; use a new command ID for a new intent.")
            lane = getattr(self, "ticket_lane", None)
            if not recovery and record and record["phase"] == "managed" and lane:
                return {"ok":True, "submitted":True, "orderId":record["order_id"], "completion_pending":True, "deduplicated":True}
            if not record or record["phase"] == "prepared":
                if lane and price is None:
                    lane.await_capacity(exclusive=True)
                workflow_step("prepare_ticket")
                # Read-only preflight can run while verified tickets are settling.
                # If capacity still fills the account afterwards, refresh the
                # observations before dispatching against the newly available slot.
                while True:
                    check_login = getattr(self.client, "prepare_login_check", None) if lane else None
                    if check_login is None:
                        prepared, login_check = self._prepare(symbol, quantity, side, price), None
                    else:
                        prepared, login_check = self._read_pair(lambda: self._prepare(symbol, quantity, side, price), check_login)
                    body, pricing, previous_ids = prepared
                    if lane is None or not lane.await_capacity(exclusive=price is None):
                        break
                # Local correlation only; Fangde has no verified request-ID lookup.
                previous = [int(row["request"]["client_request_id"]) for row in self.journal.records() if row.get("request")]
                request_id = str(max([time.time_ns() // 1_000_000, *[x + 1 for x in previous]]))
                body["client_request_id"] = request_id
                record = {"account": self.journal.account, "command_id": key, "fingerprint": fingerprint,
                          "intent": intent, "request": body, "pricing": pricing, "phase": "prepared"}
                if previous_ids is not None:
                    record["before_order_ids"] = previous_ids
                if command_source_context.get() is not None:
                    record["source"] = dict(command_source_context.get())
                self.journal.save(key, record)
                def sent():
                    check_submission_window()
                    if lane:
                        lane.check_writable()
                    record.update(phase="dispatched", sent_at=time.time())
                    self.journal.save(key, record)
                workflow_step("submit", pricing=pricing)
                try:
                    options = {"login_check": login_check} if login_check is not None else {}
                    # The login prefetch started by submit_ioc would already
                    # have expired before a long passive cancellation.
                    early_check = (ioc_cancel_after_ms if ioc_cancel_after_ms is not None
                                   else 1000 * self.journal.ioc_wait_seconds) <= 1000
                    submit_ioc = (getattr(self.client, "submit_ioc", None)
                                  if lane and kill and price is not None and early_check else None)
                    response = (submit_ioc(body, before_send=sent, **options) if submit_ioc else
                                self.client.write("submit", body, before_send=sent, **options))
                    record.update(order_id=order_id(response), phase="accepted")
                    self.journal.save(key, record)
                except AcceptedWithoutOrderNumber as error:
                    record.update(phase="accepted_without_id", acknowledged_at=time.time(), ack_detail=str(error))
                    self.journal.save(key, record)
                except ApiError as error:
                    # A server-side failure can be ambiguous even with an HTTP reply.
                    record["phase"] = "rejected" if error.result.http_status < 500 and error.result.api_code is not None else "ambiguous"
                    self.journal.save(key, record)
                    if record["phase"] == "rejected":
                        raise
                except AuthenticationRequired as error:
                    record["authentication_error"] = {"message": str(error), **error.diagnostics()}
                    if record.get("sent_at"):
                        record["phase"] = "rejected"
                    self.journal.save(key, record)
                    raise
                except (SessionError, ValueError, KeyError, OSError) as error:
                    record["failure_type"] = type(error).__name__
                    if record["phase"] == "prepared":
                        raise
                    record["phase"] = "ambiguous"
                    try:
                        self.journal.save(key, record)
                    except (SessionError, OSError) as error:
                        raise OrderUncertain("Submission journal could not be saved; inspect broker orders before continuing.",
                                             submitted=bool(record.get("order_id"))) from error
            if record["phase"] == "ambiguous" or record["phase"] == "dispatched":
                workflow_retry("Submission response is ambiguous; reconciling without resubmission")
                workflow_attempt(2)
            if not recovery and lane and price is not None and record.get("order_id") and record["phase"] == "accepted":
                return self._handoff(record,key)
            with self._completion_lock(key):
                record = self.journal.read(key)
                if record.get("result"):
                    return {**record["result"], "deduplicated":True}
                result = self._finish_order(record, key, kill)
                if lane:
                    if result["status"] not in TERMINAL:
                        lane.register(key, result["orderId"], symbol, side.upper(), quantity, record["request"].get("price"))
                    lane.finish(key, terminal=result["status"] in TERMINAL, filled=result["filledQty"])
                return result

    def _confirm_order(self, record, key, kill):
        managed = kill and getattr(self, "ticket_lane", None) and record.get("order_id")
        prepare = getattr(self.client, "prepare_cancel", None) if managed else None
        eligible = prepare and record["phase"] in {"accepted", "managed"} and not record.get("cancel_sent_at")
        later = prepare if eligible and self.journal.ioc_remaining(record) > 1 else None
        if eligible and not later:
            row, cancel_check = self._read_pair(lambda: self._reconcile(record, key), lambda: prepare(record["order_id"]))
        else:
            row, cancel_check = self._reconcile(record, key), None
        if kill and row["status"] not in TERMINAL:
            workflow_step("fok_cancel")
            row = self._cancel_one(record["order_id"], record, key, verified_row=row,
                                   cancel_check=cancel_check, prepare_late=later)
        return row

    def _finish_order(self, record, key, kill):
        workflow_step("confirm_result")
        try:
            row = self._confirm_order(record, key, kill)
            if row["status"] in {"RejectedStatus", "ExpiredStatus"}:
                record.update(phase="rejected", broker_status=row["status"], confirmed_fill=row.get("executed_qty","0"))
                self.journal.save(key, record)
                raise OrderFailed(row["status"])
            result = {"ok": True, "submitted": True, "kill": kill, "result": "api_order",
                      "status": row["status"], "filledPrice": row.get("executed_price", ""),
                      "filledQty": row.get("executed_qty", "0"), "orderId": record["order_id"]}
            if record.get("pricing"):
                result["pricing"] = record["pricing"]
            record.update(phase="finished", result=result)
            self.journal.save(key, record)
            return result
        except AuthenticationRequired:
            raise
        except (SessionError, ApiError, ValueError, OSError, KeyError) as error:
            raise OrderUncertain("Order was acknowledged but confirmation failed; inspect its recorded order ID.",
                                 submitted=bool(record.get("order_id"))) from error

    def recover_pending(self):
        """Reconcile interrupted commands before the runner accepts new work.

        Existing requests are only looked up. An acknowledged synthetic FOK may
        still need its one cancellation request after an interrupted process.
        """
        with self._lock():
            records = list(self.journal.records())
        recovered = 0
        deferred = None
        for record in records:
            if not record.get("sent_at") or record.get("phase") in {"finished", "rejected"}:
                continue
            lane = getattr(self, "ticket_lane", None)
            if lane and lane.owns(record["command_id"]):
                continue
            intent = record["intent"]
            token = command_context.set(record["command_id"])
            try:
                try:
                    self._order(intent["symbol"], intent["quantity"], intent["side"], intent["price"],
                                kill=intent["kill"], ioc_cancel_after_ms=intent.get("ioc_cancel_after_ms"), recovery=True)
                except OrderFailed as error:
                    # The exact ticket was reconciled and its terminal failure
                    # saved. It cannot fill later or block startup indefinitely.
                    LOG.warning("api_recovery_terminal_failure command_id=%s status=%s", record["command_id"], error.status)
                recovered += 1
            except OrderUncertain as error:
                # A single ambiguous acceptance must not strand unrelated
                # tickets behind it. Keep the account hold after this pass.
                if deferred is None:
                    deferred = error
            finally:
                command_context.reset(token)
        if deferred is not None:
            raise deferred
        LOG.info("api_recovery_finished recovered_commands=%d", recovered)
        return {"ok": True, "recovered": recovered}

    @logged_workflow
    def market_order(self, symbol, quantity, side, *, dry_run=False, no_submit=False):
        return self._order(symbol, quantity, side, dry_run=dry_run, no_submit=no_submit)

    @logged_workflow
    def limit_order(self, symbol, price, quantity, side, *, kill=False, ioc_cancel_after_ms=None, dry_run=False, no_submit=False):
        return self._order(symbol, quantity, side, price, kill=kill, ioc_cancel_after_ms=ioc_cancel_after_ms,
                           dry_run=dry_run, no_submit=no_submit)

    @logged_workflow
    def cancel_all(self, *, dry_run=False):
        with self._lock():
            workflow_attempt(1)
            if not dry_run:
                self._order_action_delay()
            rows = self._orders()
            if any(row.get("status") not in ACTIVE | TERMINAL for row in rows):
                raise ValueError("An unknown order status prevents cancel-all.")
            pending = [row for row in rows if row["status"] in ACTIVE and row.get("cancelable")]
            if dry_run:
                return {"dryRun": True, "canceledCount": 0, "remainingDetected": len(pending), "canceledOrders": []}
            maximum = int(self.settings.get("automation.maxCancelCount", 50))
            canceled = []
            for row in pending[:maximum]:
                identifier = order_id(row)
                key = "cancel:" + identifier
                record = self.journal.read(key) or {"account": self.journal.account, "command_id": key,
                                                   "phase": "cancel", "order_id": identifier}
                final = self._cancel_one(identifier, record, key)
                record.update(phase="finished", status=final["status"])
                self.journal.save(key, record)
                if final["status"] in {"CanceledStatus", "PartialWithdrawal"}:
                    canceled.append({"orderId": identifier, "status": final["status"]})
            remaining = [row for row in self._orders() if row["status"] not in TERMINAL]
            if remaining:
                raise OrderUncertain("Cancel-all finished with open orders remaining.")
            return {"completedAt": datetime.now(timezone.utc).isoformat(), "dryRun": False,
                    "canceledCount": len(canceled), "remainingDetected": 0, "canceledOrders": canceled}
