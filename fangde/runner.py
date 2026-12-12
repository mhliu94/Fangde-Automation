from __future__ import annotations

from fangde import latency
import json
import logging
import os
import re
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .holdings_timer import HoldingsTimer, PositionProjection
from .ticket_lane import submission_window
from .config import Settings, execution_backend
from .diagnostics import command_context, command_source_context, error_detail
from .lock import EmulatorLock
from .orders import OrderAutomation

LOG = logging.getLogger("fangde")


def command_log_fields(command):
    """Capture the trading envelope without logging arbitrary message contents."""
    fields = ("account_id", "command_id", "ts", "type", "symbol", "side", "qty_shares",
              "limit_price", "notional_usd", "time_in_force", "cancel_unfilled", "trading_enabled")
    result = {}
    for key in fields:
        if key not in command:
            continue
        value = command[key]
        if isinstance(value, str):
            value = value[:256]
        elif value is not None and type(value) not in (int, float, bool):
            value = "<invalid>"
        result[key] = value
    return result


@dataclass(frozen=True)
class CommandPlan:
    kind: str
    name: str
    arguments: dict[str, Any]


def _positive(value: Any, name: str) -> str:
    return OrderAutomation.positive_number(str(value), name)


def command_plan(command: dict[str, Any]) -> CommandPlan:
    command_type = str(command.get("type", "")).strip().upper()
    if command_type == "MARKET_ORDER":
        if command.get("notional_usd") is not None and command.get("qty_shares") is not None:
            raise ValueError("Market order cannot contain both qty_shares and notional_usd.")
        if command.get("notional_usd") is not None:
            raise ValueError("Fangde market orders require qty_shares, not notional_usd.")
        if command.get("qty_shares") is None:
            raise ValueError("Market order requires qty_shares.")
        return CommandPlan("market", "market order", {
            "symbol": OrderAutomation.normalize_symbol(str(command.get("symbol", ""))),
            "quantity": _positive(command["qty_shares"], "qty_shares"),
            "side": OrderAutomation.normalize_side(str(command.get("side", ""))),
        })
    if command_type in {"LIMIT_ORDER", "LIMIT_ORDER_IOC", "LIMIT_ORDER_FOK"}:
        kill = (
            command_type in {"LIMIT_ORDER_IOC", "LIMIT_ORDER_FOK"}
            or str(command.get("time_in_force", "")).strip().upper() in {"IOC", "FOK"}
            or command.get("cancel_unfilled") is True
        )
        timing = {}
        if "ioc_cancel_after_ms" in command:
            delay = command["ioc_cancel_after_ms"]
            if not kill or type(delay) is not int or not 0 <= delay <= 300_000:
                raise ValueError("IOC cancellation delay must be an integer from 0 to 300000 ms")
            timing["ioc_cancel_after_ms"] = delay
        return CommandPlan("limit", "immediate-or-cancel limit order" if kill else "limit order", {
            "symbol": OrderAutomation.normalize_symbol(str(command.get("symbol", ""))),
            "price": _positive(command.get("limit_price"), "limit_price"),
            "quantity": _positive(command.get("qty_shares"), "qty_shares"),
            "side": OrderAutomation.normalize_side(str(command.get("side", ""))),
            "kill": kill,
            **timing,
        })
    if command_type == "CANCEL_ORDER":
        identifier = command.get("order_id")
        if (not isinstance(identifier, str) or not identifier or identifier != identifier.strip()
                or len(identifier) > 256 or any(ord(c) < 32 for c in identifier)):
            raise ValueError("CANCEL_ORDER requires an exact broker order_id.")
        return CommandPlan("cancel", "cancel one order", {"identifier": identifier})
    if command_type == "CANCEL_OPEN_ORDERS":
        return CommandPlan("cancel", "cancel all orders", {})
    if command_type == "SET_TRADING_ENABLED":
        value = command.get("trading_enabled")
        if isinstance(value, bool):
            enabled = value
        else:
            normalized = str(value).strip().casefold()
            if normalized in {"1", "true", "yes", "on", "enabled"}:
                enabled = True
            elif normalized in {"0", "false", "no", "off", "disabled"}:
                enabled = False
            else:
                raise ValueError(f"trading_enabled must be boolean: {value}")
        return CommandPlan("state", "trading status change", {"enabled": enabled})
    return CommandPlan("ignore", command_type, {})


def nullable_number(value: Any) -> float | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text in {"-", "--", "N/A"}:
        return None
    negative = text.startswith("(") and text.endswith(")")
    clean = re.sub(r"[^0-9.\-]", "", text)
    try:
        number = float(clean)
    except ValueError:
        return None
    return -abs(number) if negative else number


def holdings_snapshot(holdings: dict, settings: Settings, trading_enabled: bool) -> dict:
    cash_by_currency: dict[str, float] = {}
    for balance in holdings.get("cash", {}).get("balances", []) or []:
        currency = str(balance.get("currency", "")).strip().upper()
        amount = nullable_number(balance.get("balance"))
        if re.fullmatch(r"[A-Z]{3}", currency) and amount is not None:
            cash_by_currency[currency] = amount
    cash = cash_by_currency.get("USD")
    if cash is None:
        cash = nullable_number(holdings.get("cash", {}).get("totalUsd"))
    if cash is None:
        cash = nullable_number(holdings.get("portfolio", {}).get("overview", {}).get("cash"))
    raw_positions = holdings.get("positions")
    if raw_positions is None:
        raw_positions = holdings.get("portfolio", {}).get("positions", [])
    positions = []
    for position in raw_positions or []:
        symbol = str(position.get("symbol", "")).strip().upper()
        quantity = nullable_number(position.get("quantity"))
        if not symbol or quantity in {None, 0}:
            continue
        mapped: dict[str, Any] = {
            "symbol": symbol,
            "qty": quantity,
            "avg_price": nullable_number(position.get("cost")),
        }
        for name in ("marketPrice", "marketValue", "dailyPL", "dailyPLPercent"):
            value = nullable_number(position.get(name))
            if value is not None:
                mapped[name] = value
        positions.append(mapped)
    timestamp = datetime.now(timezone.utc).isoformat()
    queried = str(holdings.get("queriedAt", "")).strip()
    if queried:
        try:
            timestamp = datetime.fromisoformat(queried.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()
        except ValueError:
            pass
    return {
        "account_id": settings.require("fangde.accountId"),
        "account_num_id": settings.get("fangde.accountNumId"),
        "cash": cash or 0.0,
        "cash_by_currency": cash_by_currency,
        "available_cash_by_currency": {"USD": cash_by_currency["USD"]} if "USD" in cash_by_currency else {},
        "cash_basis": "Fangde USD avail_amt",
        "positions": positions,
        "ts": timestamp,
        "trading_enabled": trading_enabled,
    }


def command_is_stale(command: dict, maximum_age: float, *, now: datetime | None = None) -> bool:
    if maximum_age <= 0:
        return False
    value = str(command.get("ts", "")).strip()
    if not value:
        return True
    try:
        issued = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if issued.tzinfo is None:
            issued = issued.replace(tzinfo=timezone.utc)
    except ValueError:
        return True
    return ((now or datetime.now(timezone.utc)) - issued.astimezone(timezone.utc)).total_seconds() > maximum_age


class TradingRunner:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.backend = execution_backend(settings)
        self.api_executor = None
        self.order_publisher = None
        self.order_monitor = None
        self.state_path = settings.work_dir / "trading-state.json"
        self.stop_path = settings.work_dir / "runner.stop"
        self.pid_path = settings.work_dir / "runner.pid.json"
        self.lock_path = settings.work_dir / "emulator.lock"
        self.lock_timeout = float(settings.get("automation.lockTimeoutSeconds", 300))
        self.running = True
        self._recovery_blocked = False
        self._recovery_lock = threading.Lock()
        self._recovery_generation = 0
        self._runtime_reconciliation = False
        from .account_delta import AccountDeltaPublisher
        self._account_deltas = AccountDeltaPublisher(clock=lambda: time.monotonic())
        self._blocked_wait = threading.Event()
        self.holdings = None
        self.holdings_timer = None
        self._first_checkpoint = True

    def _followup_failure(self, command_id, error):
        from .api import AuthenticationRequired
        if isinstance(error, AuthenticationRequired):
            self._authentication_required(error)
        else:
            self._hold_account()

    def _hold_account(self):
        with self._recovery_lock:
            self._recovery_generation += 1
            self._runtime_reconciliation = True

    def _reconcile_account(self):
        from .api_trading import OrderUncertain
        with self._recovery_lock:
            if not (self._recovery_blocked or self._runtime_reconciliation) or self.api_executor is None:
                return
            generation = self._recovery_generation
        try:
            self.api_executor.recover_pending()
        except OrderUncertain:
            return
        lane = getattr(self.api_executor, "ticket_lane", None)
        if lane is not None and any(row["state"] == "blocked" for row in lane.pending()):
            return
        with self._recovery_lock:
            if generation == self._recovery_generation:
                self._runtime_reconciliation = self._recovery_blocked = False
                self._blocked_wait.set()

    def _observe_positions(self, snapshots):
        lane = getattr(getattr(self,"api_executor",None), "ticket_lane", None)
        if lane is not None:
            lane.observe(snapshots)
        if self.holdings is not None:
            try:
                self.holdings.observe(snapshots)
            except Exception as error:
                LOG.error("Position delta delivery deferred error_type=%s", type(error).__name__)

    def _publish_account_update(self, producer, topic, snapshot, full=False):
        return self._account_deltas.publish(snapshot, lambda event:
            self._publish_snapshot(producer, topic, event, key=snapshot['account_id'],
                timeout=float(self.settings.get('kafka.deliveryTimeoutSeconds', 10))),
            force=full, automatic_checkpoint=False) or (-1, -1)

    def _holdings_tick(self, producer):
        from .api import AuthenticationRequired
        token = self.holdings.begin()
        try:
            result = self._operation("holdings", {})
            if self.backend == "api" and self.order_monitor is None:
                try:
                    self._publish_orders(producer, result.get("orders", []))
                except Exception as error:
                    LOG.error("Order status refresh failed error_type=%s", type(error).__name__)
            self._reconcile_account()
            self.holdings.checkpoint(token, holdings_snapshot(result, self.settings, self._trading_enabled()))
            if self.backend == "api" and self.running:
                (self.settings.work_dir / "api/authentication.json").unlink(missing_ok=True)
            LOG.info("Published timer holdings checkpoint.")
        except AuthenticationRequired as error:
            self._authentication_required(error)
            return
        except Exception as error:
            LOG.error("Holdings publication failed error_type=%s", type(error).__name__)
            if self.backend == "api" and self.order_monitor is None:
                try:
                    self._publish_orders(producer, [])
                except Exception as delivery_error:
                    LOG.error("Order status retry deferred error_type=%s", type(delivery_error).__name__)
            raise

    def _signal(self, signum, frame) -> None:
        LOG.info("Signal %s received; stopping after the current operation.", signum)
        self.running = False

    def _trading_enabled(self) -> bool:
        if self._recovery_blocked or self._runtime_reconciliation:
            return False
        try:
            return bool(json.loads(self.state_path.read_text(encoding="utf-8"))["tradingEnabled"])
        except (OSError, ValueError, KeyError, TypeError):
            return bool(self.settings.get("fangde.tradingEnabledDefault", False))

    def _set_trading_enabled(self, enabled: bool) -> None:
        from .api import save_session
        save_session(self.state_path, {
            "tradingEnabled": enabled,
            "updatedAt": datetime.now(timezone.utc).isoformat(),
        })

    def _operation(self, kind: str, arguments: dict[str, Any]) -> dict:
        if self.backend == "api":
            from .api_trading import ApiTrading
            if self.api_executor is None:
                self.api_executor = ApiTrading(self.settings)
            method = {"market": "market_order", "limit": "limit_order", "cancel": "cancel_all", "holdings": "query", "recover": "recover_pending"}.get(kind)
            if kind == "cancel" and "identifier" in arguments:
                method = "cancel_order"
            if method is None:
                raise ValueError(f"Unknown operation: {kind}")
            if kind == "holdings" and self.order_monitor is not None:
                arguments = dict(arguments, include_orders=False)
            return getattr(self.api_executor, method)(**arguments)
        raise ValueError("Only the Fangde API backend is supported.")

    def _write_pid(self) -> None:
        record = {
            "pid": os.getpid(),
            "startedAt": datetime.now(timezone.utc).isoformat(),
            "config": str(self.settings.path),
            "backend": self.backend,
        }
        run_log = os.environ.get("FANGDE_RUN_LOG", "").strip()
        if run_log:
            record["log"] = run_log
        self.pid_path.write_text(json.dumps(record) + "\n", encoding="utf-8")

    @staticmethod
    def _publish_snapshot(producer, topic: str, snapshot: dict, *, timeout: float = 10,
                          key: str = "", description: str = "holdings snapshot") -> tuple[int, int]:
        delivery: dict[str, Any] = {"reported": False, "error": None, "partition": -1, "offset": -1}

        def delivered(error, message) -> None:
            delivery["reported"] = True
            if error is not None:
                delivery["error"] = str(error)
                return
            delivery["partition"] = int(message.partition())
            delivery["offset"] = int(message.offset())

        producer.produce(
            topic,
            # Existing account-details publishers serialize their nominally
            # null string key as zero-length bytes. A true Kafka null key is
            # rejected by this topic with INVALID_RECORD.
            key=key,
            value=json.dumps(snapshot, separators=(",", ":"), allow_nan=False),
            on_delivery=delivered,
        )
        remaining = int(producer.flush(timeout))
        if delivery["error"] is not None:
            raise RuntimeError(f"Kafka rejected the {description}: {delivery['error']}")
        if remaining:
            raise RuntimeError(
                f"Kafka did not deliver the {description} within {timeout:g} seconds; "
                f"{remaining} message(s) remain queued."
            )
        if not delivery["reported"]:
            raise RuntimeError(f"Kafka returned no delivery report for the {description}.")
        return int(delivery["partition"]), int(delivery["offset"])

    def _publish_orders(self, producer, snapshots):
        self._observe_positions(snapshots)
        from .order_status import OrderStatusPublisher
        if self.order_publisher is None:
            self.order_publisher = OrderStatusPublisher(self.settings)
        topic = str(self.settings.get("kafka.orderStatusTopic", "order-status")).strip()
        if not topic:
            raise ValueError("kafka.orderStatusTopic must not be empty.")

        def deliver(snapshot):
            self._observe_positions([snapshot])
            key = json.dumps([snapshot["account_id"], snapshot["order_id"]], separators=(",", ":"))
            if len(json.dumps(snapshot, separators=(",", ":"), allow_nan=False).encode()) > 65536:
                raise ValueError("Order snapshot exceeds KTrader's 64 KiB limit.")
            return self._publish_snapshot(producer, topic, snapshot, key=key, description="order snapshot",
                                          timeout=float(self.settings.get("kafka.deliveryTimeoutSeconds", 10)))

        return self.order_publisher.publish(snapshots, deliver)

    def _publish_holdings(self, producer, topic, snapshot):
        # Full account snapshots also establish freshness at the control server.
        # Publish every successful query, even when only its timestamp changed.
        return self._publish_snapshot(producer, topic, snapshot,
            timeout=float(self.settings.get("kafka.deliveryTimeoutSeconds", 10)))

    def _reject_unsubmitted(self, command, reason, *, require_broker_refusal=False):
        """Persist terminal feedback before committing a discarded command.

        The durable dispatch marker is the authority: absence from a broker list
        or a timeout is never sufficient proof of rejection.
        """
        from .order_status import OrderStatusPublisher, recorded_broker_refusal, rejection_snapshot
        from .workflows import OrderJournal
        identifier = str(command["command_id"])
        with EmulatorLock(self.settings.work_dir / "api/operation.lock", self.lock_timeout):
            journal = OrderJournal(self.settings.work_dir / "api/orders",
                                   str(self.settings.require("fangde.accountId")))
            record = journal.read(identifier)
            publisher = OrderStatusPublisher(self.settings)
            if publisher.has_rejection(identifier):
                return True
            if record and (record.get("sent_at") or record.get("order_id")):
                snapshot = recorded_broker_refusal(record, self.settings)
                if snapshot is None:
                    return False
            elif require_broker_refusal:
                return False
            else:
                snapshot = rejection_snapshot(command, self.settings, reason=reason,
                                              observed_at=datetime.now(timezone.utc))
            publisher.stage([snapshot])
        if self.order_monitor:
            self.order_monitor.wake()
        LOG.warning("Unsubmitted command rejection persisted command_id=%s.", identifier)
        return True

    def run(self, *, live: bool = False) -> None:
        # Prevent an Android and API runner (or two API runners) from consuming
        # simultaneously and overwriting each other's PID/command state.
        with EmulatorLock(self.settings.work_dir / "runner.lock", 0):
            from .api import AuthenticationRequired
            if live:
                self._set_trading_enabled(True)
                LOG.info("Live trading enabled for account_id=%s.", self.settings.require("fangde.accountId"))
            try:
                if self.backend == "api":
                    from .api_trading import OrderUncertain
                    try:
                        self._operation("recover", {})
                    except OrderUncertain:
                        # Preserve the unresolved journal and Kafka offsets. Keep
                        # read-only account/order reporting available for reconciliation.
                        self._recovery_blocked = True
                        LOG.error("Order reconciliation required. Command consumption resumes after verification.")
                    if self.api_executor is not None:
                        self.api_executor.price_books.start()
                self._run_kafka()
            except AuthenticationRequired as error:
                self._authentication_required(error)
            finally:
                if self.api_executor is not None:
                    self.api_executor.price_books.close()

    def _authentication_required(self, error) -> None:
        from .api import save_session
        directory = self.settings.work_dir / "api"
        self.running = False
        save_session(directory / "authentication.json", {
            "state": "authentication_required", "account_id": self.settings.get("fangde.accountId"),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "message": str(error),
            "command_id": command_context.get(),
            "source": command_source_context.get(),
            **error.diagnostics(),
        })
        self.running = False
        LOG.error("Runner stopped intake: authentication_required. %s", error)

    def _status_replay(self, producer, account_id):
        from .order_status import OrderStatusPublisher
        from .status_replay import StatusReplay

        def lookup(command_id, ticket):
            journal = getattr(self.api_executor, "journal", None)
            return OrderStatusPublisher(self.settings).replay_snapshot(journal, command_id, ticket)

        def send(snapshot):
            topic = str(self.settings.get("kafka.orderStatusTopic", "order-status")).strip()
            key = json.dumps([account_id, snapshot["order_id"]], separators=(",", ":"))
            self._publish_snapshot(producer, topic, snapshot, key=key, description="status replay", timeout=3)

        return StatusReplay(account_id, lookup, send)

    def _run_kafka(self) -> None:
        from .api_trading import OrderUncertain
        from .api import AuthenticationRequired
        try:
            from confluent_kafka import Consumer, KafkaException, Producer
        except ImportError as exc:
            raise RuntimeError(
                "Kafka support is not installed. Run: .venv/bin/pip install '.[kafka]'"
            ) from exc
        account_id = str(self.settings.require("fangde.accountId"))
        bootstrap = str(self.settings.require("kafka.bootstrapServers"))
        command_topic = str(self.settings.require("kafka.commandTopic"))
        details_topic = str(self.settings.require("kafka.accountDetailsTopic"))
        group = str(self.settings.require("kafka.consumerGroupId"))
        interval = float(self.settings.get("kafka.holdingsIntervalSeconds", 30))
        poll_seconds = float(self.settings.get("kafka.pollTimeoutSeconds", 1))
        maximum_age = float(self.settings.get("kafka.maxCommandAgeSeconds", 300))
        commit_failed = bool(self.settings.get("kafka.commitFailedCommands", True))
        consumer = Consumer({
            **self.settings.kafka_client_config,
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": str(self.settings.get("kafka.autoOffsetReset", "latest")),
            "max.poll.interval.ms": int(self.settings.get("kafka.maxPollIntervalMilliseconds", 900000)),
            "session.timeout.ms": int(self.settings.get("kafka.sessionTimeoutMilliseconds", 10000)),
        })
        producer = Producer({
            **self.settings.kafka_client_config,
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": int(self.settings.get("kafka.producerLingerMilliseconds", 5)),
        })
        replay = self._status_replay(producer, account_id)
        if self.stop_path.exists():
            self.stop_path.unlink()
        self._write_pid()
        signal.signal(signal.SIGTERM, self._signal)
        signal.signal(signal.SIGINT, self._signal)
        subscribed = not self._recovery_blocked
        if subscribed:
            consumer.subscribe([command_topic])
        self.holdings = PositionProjection(lambda state, full:
            self._publish_account_update(producer, details_topic, state, full))
        self.holdings_timer = HoldingsTimer(lambda: self._holdings_tick(producer), interval)
        LOG.info("Runner started for account_id=%s topic=%s backend=%s holdings_interval_s=%g.",
                 account_id, command_topic, self.backend, interval)
        try:
            if self.api_executor is not None:
                from .order_monitor import OrderMonitor
                order_producer = Producer({**self.settings.kafka_client_config,
                    "bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True,
                    "linger.ms": 0,
                    "delivery.timeout.ms": max(1000, int(float(self.settings.get("kafka.deliveryTimeoutSeconds", 10)) * 1000)),
                    "request.timeout.ms": max(1000, int(float(self.settings.get("kafka.deliveryTimeoutSeconds", 10)) * 1000)),
                })
                self.order_monitor = OrderMonitor(self, order_producer)
                self.api_executor.on_order_observed = self.order_monitor.wake
                self.order_monitor.start()
            if self.backend == "api" and self.order_monitor is not None and callable(getattr(self.api_executor,"start_ticket_lane",None)):
                self.api_executor.start_ticket_lane(self._followup_failure)
            self.holdings_timer.start(wait_initial=True)
            while self.running and not self.stop_path.exists():
                if self._recovery_blocked:
                    self._blocked_wait.wait(min(0.5, poll_seconds))
                    continue
                if not subscribed:
                    consumer.subscribe([command_topic])
                    subscribed = True
                message = consumer.poll(poll_seconds)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                command_id = "<unparsed>"
                command_type = "<unparsed>"
                received_ms = latency.now_ms()
                command_started = time.perf_counter()
                command_stage = "decode"
                command_outcome = "success"
                command_reason = None
                committed = False
                log_command = True
                command_token = None
                source_token = None
                command = None
                plan = None
                source = {"topic": command_topic, "partition": message.partition(), "offset": message.offset()}
                try:
                    command = json.loads(message.value().decode("utf-8"))
                    if replay.accept(command):
                        log_command = False
                        consumer.commit(message=message, asynchronous=False)
                        continue
                    if not isinstance(command, dict):
                        raise ValueError("Kafka command must be a JSON object.")
                    command_id = str(command.get("command_id") or "<missing>")
                    if self.backend == "api" and command_id == "<missing>":
                        command_id = f"kafka:{command_topic}:{message.partition()}:{message.offset()}"
                    command["command_id"] = command_id
                    command_type = str(command.get("type", ""))
                    command_token = command_context.set(command_id)
                    command_stage = "validate"
                    if str(command.get("account_id", "")).strip() != account_id:
                        log_command = False
                        consumer.commit(message=message, asynchronous=False)
                        continue
                    latency.received(command, message, received_ms)
                    source_token = command_source_context.set(source)
                    LOG.info("Command received %s", error_detail(json.dumps({
                        "source": source, "command": command_log_fields(command),
                    }, separators=(",", ":")), self.settings))
                    plan = command_plan(command)
                    if command_is_stale(command, maximum_age):
                        command_outcome, command_reason = "ignored", "stale"
                        if plan.kind in {"market", "limit"}:
                            self._reject_unsubmitted(command, "Command expired before submission")
                        command_stage = "commit"
                        consumer.commit(message=message, asynchronous=False)
                        committed = True
                        continue
                    if plan.kind in {"market", "limit"}:
                        from .order_status import OrderStatusPublisher
                        if OrderStatusPublisher(self.settings).has_rejection(command_id):
                            command_outcome, command_reason = "ignored", "previously_rejected"
                            consumer.commit(message=message, asynchronous=False)
                            committed = True
                            continue
                    if plan.kind == "ignore":
                        command_outcome, command_reason = "ignored", "unsupported_type"
                    elif plan.kind == "state":
                        command_stage = "persist_trading_state"
                        trading_enabled = bool(plan.arguments["enabled"])
                        self._set_trading_enabled(trading_enabled)
                        LOG.info("Trading state changed command_id=%s trading_enabled=%s.",
                                 command_id, trading_enabled)
                    elif plan.kind in {"market", "limit"} and self._runtime_reconciliation:
                        command_outcome, command_reason = "ignored", "account_reconciliation"
                        self._reject_unsubmitted(command, "Account has an unresolved ticket; reconciliation required")
                    elif plan.kind != "cancel" and not self._trading_enabled():
                        command_outcome, command_reason = "ignored", "trading_disabled"
                        self._reject_unsubmitted(command, "Trading disabled before submission")
                    else:
                        command_stage = "execute"
                        LOG.info("Executing %s command_id=%s.", plan.name, command_id)
                        with latency.span("command_execution", plan.kind, command), submission_window(
                                lambda: not self.running or command_is_stale(command, maximum_age)):
                            outcome = self._operation(plan.kind, plan.arguments)
                            if isinstance(outcome,dict) and outcome.get("completion_pending"):
                                command_outcome = "acknowledged_pending"
                    command_stage = "commit"
                    consumer.commit(message=message, asynchronous=False)
                    committed = True
                except Exception as error:
                    log_command = True
                    command_outcome = "failure"
                    command_reason = type(error).__name__
                    LOG.error("Command processing failed command_id=%s stage=%s error_type=%s error=%r.",
                              command_id, command_stage, type(error).__name__, error_detail(error, self.settings))
                    if isinstance(error, OrderUncertain):
                        self._hold_account()
                    if isinstance(error, AuthenticationRequired):
                        self._authentication_required(error)
                        # The order monitor stops with intake. Flush a proven
                        # placement refusal before shutdown. A login challenge
                        # alone provides no evidence of a rejected order.
                        if (command_stage == "execute" and plan.kind in {"market", "limit"}
                                and self._reject_unsubmitted(command, str(error), require_broker_refusal=True)):
                            try:
                                self._publish_orders(producer, [])
                            except Exception as delivery_error:
                                LOG.error("Order refusal delivery deferred to the durable outbox: %s",
                                          type(delivery_error).__name__)
                            consumer.commit(message=message, asynchronous=False)
                            committed = True
                    elif not commit_failed:
                        raise
                    else:
                        if (plan is not None and plan.kind in {"market", "limit"}
                                and not getattr(error, "submitted", False)):
                            # If durable feedback cannot be stored, do not commit:
                            # stop intake and retain the command for recovery.
                            self._reject_unsubmitted(command, error_detail(error, self.settings))
                        consumer.commit(message=message, asynchronous=False)
                        committed = True
                        LOG.warning("Committed failed command to prevent unsafe replay. command_id=%s", command_id)
                finally:
                    if log_command:
                        LOG.info("Command finished %s", json.dumps({
                            "command_id": command_id, "type": command_type, "outcome": command_outcome,
                            "reason": command_reason, "stage": command_stage, "committed": committed,
                            "source": source,
                            "elapsed_s": round(time.perf_counter() - command_started, 3),
                        }, separators=(",", ":")))
                    if command_token is not None:
                        command_context.reset(command_token)
                    if source_token is not None:
                        command_source_context.reset(source_token)
        finally:
            if self.backend == "api" and callable(getattr(self.api_executor,"stop_ticket_lane",None)):
                self.api_executor.stop_ticket_lane()
            self.holdings_timer.close()
            if self.order_monitor is not None:
                self.order_monitor.close()
                self.order_monitor = None
            replay.close()
            consumer.close()
            producer.flush(5)
            try:
                record = json.loads(self.pid_path.read_text(encoding="utf-8"))
                if int(record.get("pid", -1)) == os.getpid():
                    self.pid_path.unlink(missing_ok=True)
                    self.stop_path.unlink(missing_ok=True)
            except (OSError, ValueError, TypeError):
                pass
            LOG.info("Runner stopped.")


def runner_status(settings: Settings) -> dict:
    path = settings.work_dir / "runner.pid.json"
    try:
        record = json.loads(path.read_text(encoding="utf-8"))
        pid = int(record["pid"])
    except (OSError, ValueError, KeyError, TypeError):
        authentication = settings.work_dir / "api/authentication.json"
        try:
            state = json.loads(authentication.read_text())
            if state.get("account_id") == settings.get("fangde.accountId"):
                return {"running": False, **state}
        except (OSError, ValueError):
            pass
        return {"running": False}
    try:
        os.kill(pid, 0)
    except OSError:
        return {"running": False, "stalePid": pid}
    command = ""
    try:
        command = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    except OSError:
        pass
    if "fangde" not in command.casefold():
        return {"running": False, "stalePid": pid}
    return {"running": True, **record}


def request_runner_stop(settings: Settings, *, force: bool = False) -> dict:
    status = runner_status(settings)
    if not status.get("running"):
        return {"requested": False, "reason": "runner is not running"}
    stop = settings.work_dir / "runner.stop"
    stop.write_text(datetime.now(timezone.utc).isoformat() + "\n", encoding="utf-8")
    if force:
        os.kill(int(status["pid"]), signal.SIGTERM)
    return {"requested": True, "pid": status["pid"], "forced": force}
