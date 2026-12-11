import json
from pathlib import Path
import sys
import tempfile
from datetime import datetime, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fangde.api import AuthenticationRequired
from fangde.config import Settings
from fangde.runner import TradingRunner, runner_status
from fangde.monitor import FangdeController
from tests.test_runner import FakeProducer


class AuthenticationIntakeTests(unittest.TestCase):
    def test_auth_stop_commits_only_a_confirmed_broker_refusal(self):
        from fangde.order_status import OrderStatusPublisher, rejection_id
        from fangde.workflows import OrderJournal
        for failure_stage in ("holdings", "market", "refused", "refused_offline", "uncertain"):
            with self.subTest(stage=failure_stage), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                settings = Settings({"fangde": {"backend": "api", "accountId": "account-a", "tradingEnabledDefault": True},
                    "kafka": {"bootstrapServers": "offline", "commandTopic": "commands", "accountDetailsTopic": "details",
                              "consumerGroupId": "account-a"}}, root / "config.json", root)
                runner = TradingRunner(settings)
                message = Mock()
                message.partition.return_value = 0
                message.offset.return_value = 123
                message.error.return_value = None
                message.value.return_value = json.dumps({"type": "MARKET_ORDER", "account_id": "account-a",
                    "command_id": "test", "ts": datetime.now(timezone.utc).isoformat(), "symbol": "BIYA", "side": "Buy", "qty_shares": 1}).encode()
                consumer = Mock()
                consumer.poll.return_value = message
                kafka = SimpleNamespace(Consumer=Mock(return_value=consumer), Producer=Mock(return_value=FakeProducer()), KafkaException=RuntimeError)
                def operation(kind, arguments):
                    if kind == "market" and failure_stage in ("refused", "refused_offline", "uncertain"):
                        journal = OrderJournal(settings.work_dir / "api/orders", "account-a")
                        journal.save("test", {
                            "command_id": "test", "account": "account-a",
                            "sent_at": datetime.now(timezone.utc).timestamp(),
                            "phase": "ambiguous" if failure_stage == "uncertain" else "rejected",
                            "intent": dict(arguments, price=None),
                        })
                    if kind == failure_stage or (kind == "market" and failure_stage != "holdings"):
                        raise AuthenticationRequired("Phone verification required in the app.",api_code=1107,
                                                     http_status=200,endpoint='/trade/index/orderActionAdd')
                    return {"positions": []}
                original = runner._publish_orders
                def deliver(producer, rows):
                    if failure_stage == "refused_offline" and not runner.running:
                        raise RuntimeError("Synthetic delivery failure")
                    return original(producer, rows)

                with patch.object(runner, "_publish_orders", side_effect=deliver), patch.dict(sys.modules, {"confluent_kafka": kafka}), patch("fangde.runner.signal.signal"), \
                     patch.object(runner, "_operation", side_effect=operation), self.assertLogs("fangde", level="ERROR"):
                    runner.run()
                publisher = OrderStatusPublisher(settings)
                if failure_stage.startswith("refused"):
                    consumer.commit.assert_called_once()
                    saved = publisher._read(rejection_id("test"))
                    snapshot = saved["pending" if failure_stage == "refused_offline" else "published"]
                    self.assertEqual(snapshot["command_id"], "test")
                    self.assertEqual(snapshot["status"], "REJECTED")
                    self.assertEqual(snapshot["filled_quantity"], 0)
                else:
                    consumer.commit.assert_not_called()
                    self.assertFalse(publisher.has_rejection("test"))
                consumer.close.assert_called_once()
                self.assertEqual(consumer.poll.call_count, 0 if failure_stage == "holdings" else 1)
                status = runner_status(settings)
                self.assertFalse(status["running"])
                self.assertEqual(status["state"], "authentication_required")
                self.assertEqual(status["api_code"],1107)
                self.assertEqual(status["http_status"],200)
                self.assertEqual(status["endpoint"],'/trade/index/orderActionAdd')
                self.assertEqual(status["command_id"],"test" if failure_stage != "holdings" else None)
                self.assertEqual(status["source"],
                                 {"topic":"commands","partition":0,"offset":123} if failure_stage != "holdings" else None)
                self.assertTrue(FangdeController(settings).script_status()["authentication_required"])


if __name__ == "__main__":
    unittest.main()
