"""Offline IB callbacks through the pinned decoder and both account entry points."""

from datetime import datetime, timezone
from copy import copy
from decimal import Decimal
from importlib import import_module
from importlib.util import find_spec
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

import test_accounts_execution as fixtures

from fertile_finance.runtime.account_gateway import _fill_ms
from fertile_finance.runtime.execution_checks import Halt


@unittest.skipUnless(find_spec("ibapi"), "dedicated execution SDK")
class OrderReports(unittest.TestCase):
    def start(self, channel):
        f = fixtures.AccountWorker()
        self.addCleanup(f.doCleanups)
        f.setUp()
        self.alias = f.entity(channel)
        self.permit = f.permit(channel)
        f.now = fixtures.DAY.opens + fixtures.SECOND
        f.publish()
        self.transport = f.native.return_value[1]
        self.channel = channel
        self.f = f
        return f

    def replay(self, parts, *, final=True, zone="Asia/Shanghai", price=Decimal("99.5")):
        decoder = import_module("ibapi.decoder")
        f = self.f

        def submit(client, msg):
            f.messages.append(msg.order)
            codec = decoder.Decoder(client.wrapper, 219)

            def send(kind, proto):
                getattr(codec, "process" + kind + "MsgProtoBuf")(
                    proto.SerializeToString()
                )

            def status(name, filled):
                send(
                    "OrderStatus",
                    decoder.OrderStatusProto(
                        orderId=msg.orderId,
                        clientId=client.cid,
                        permId=7000001,
                        status=name,
                        filled=str(filled),
                        remaining=str(20 - filled),
                        avgFillPrice=price if filled else 0,
                    ),
                )

            status("Submitted", 0)
            now = datetime.fromtimestamp(f.now // fixtures.SECOND, ZoneInfo(zone))
            for suffix, qty, px, cumulative, fee in parts:
                event = decoder.ExecutionDetailsProto(reqId=-1)
                event.contract.conId = 37
                x = event.execution
                x.orderId = msg.orderId
                x.clientId = client.cid
                x.permId = 7000001
                x.execId = "000abcd0.000abcd0." + suffix
                x.time = now.strftime("%Y%m%d  %H:%M:%S ") + zone
                x.acctNumber = client.account
                x.side = "BOT"
                x.shares = str(qty)
                x.cumQty = str(cumulative)
                x.price = px
                x.orderRef = msg.order.orderRef
                x.isPriceRevisionPending = False
                send("ExecutionData", event)
                if fee is not None:
                    send(
                        "CommissionAndFeesReport",
                        decoder.CommissionAndFeesReportProto(
                            execId=x.execId,
                            commissionAndFees=Decimal(fee),
                            currency="USD",
                        ),
                    )
            if final:
                status("Filled", 20)

        with patch.object(self.transport, "placeOrderProtoBuf", submit):
            return f.run_once(self.channel, self.permit)

    def booked(self):
        with self.f.coordinator.risk_engine._immediate_tx() as db:
            rows = db.execute(
                "SELECT broker_fill_id,filled_quantity,fill_price,broker_fee "
                "FROM coordinated_fill_receipts ORDER BY broker_fill_id"
            )
            return [(k[-5:], q, Decimal(p), Decimal(fee)) for k, q, p, fee in rows]

    def test_numeric_corrections_out_of_order_and_repeated_do_not_add_quantity(self):
        self.start("live")
        receipt = self.replay(
            [
                ("01.09", 10, 98, 10, "0.75"),
                ("01.10", 10, 99, 10, "0.12"),
                ("01.01", 10, 97, 10, None),
                ("01.10", 10, 99, 10, "0.12"),
                ("02.01", 10, 100, 20, "0.15"),
            ]
        )
        self.assertEqual(receipt["status"], "filled", receipt)
        self.assertEqual(
            self.booked(),
            [("01.10", 10, 99, Decimal("0.12")), ("02.01", 10, 100, Decimal("0.15"))],
        )

    def test_correction_does_not_replace_missing_second_execution(self):
        self.start("paper")
        receipt = self.replay(
            [
                ("01.01", 10, 99, 10, "0.1"),
                ("01.02", 10, 99, 10, "0.1"),
            ],
            zone="UTC",
        )
        self.assertEqual(receipt["status"], "reconcile_required")
        self.assertEqual(self.booked(), [])

    def test_full_paper_execution_can_be_corrected_before_terminal_status(self):
        self.start("paper")
        receipt = self.replay(
            [
                ("01.01", 20, 98, 20, "0.7"),
                ("01.02", 20, 99, 20, "0.16"),
            ],
            price=Decimal(99),
        )
        self.assertEqual((receipt["status"], receipt["held"]), ("filled", 20))
        self.assertEqual(self.booked(), [("01.02", 20, 99, Decimal("0.16"))])

    def test_missing_final_status_with_full_execution_and_actual_fee(self):
        self.start("live")
        receipt = self.replay(
            [("01.01", 20, 99, 20, "0.15")], final=False, zone="America/Chicago"
        )
        self.assertEqual((receipt["status"], receipt["held"]), ("filled", 20), receipt)
        self.assertEqual(self.booked(), [("01.01", 20, 99, Decimal("0.15"))])

    def test_mismatched_average_never_updates_the_ledger(self):
        self.start("live")
        receipt = self.replay([("01.01", 20, 99, 20, "0.15")], price=Decimal("99.5"))
        self.assertEqual(receipt["status"], "reconcile_required")
        self.assertEqual(self.booked(), [])

    def test_missing_callbacks_refreshes_both_snapshots_once_for_partial_ioc(self):
        f = self.start("paper")
        f.partial = Decimal(7)
        original = self.transport.placeOrderProtoBuf

        def lost(client, message):
            with (
                patch.object(client.wrapper, "orderStatus"),
                patch.object(client.wrapper, "execDetails"),
                patch.object(client.wrapper, "commissionAndFeesReport"),
            ):
                original(client, message)

        with (
            self.short_report_timeout(),
            patch.object(self.transport, "placeOrderProtoBuf", lost),
        ):
            result = f.run_once("paper", self.permit)
        self.assertEqual(result["status"], "partially_filled_cancelled", result)
        self.assertEqual((result["held"], result["last_order"]["filled"]), (7, 7))
        self.assertEqual(len(f.messages), 1)
        self.assertEqual(len(self.booked()), 1)

    @staticmethod
    def short_report_timeout():
        # Keep the real condition and socket-thread startup checks. Only
        # shorten report deadlines in intentionally incomplete sessions.
        wait = fixtures.paper_gateway.Gateway._wait

        def bounded_wait(gateway, predicate, *, timeout=12):
            if gateway.sent or gateway.queried_executions:
                timeout = 1
            return wait(gateway, predicate, timeout=timeout)

        return patch.object(fixtures.paper_gateway.Gateway, "_wait", bounded_wait)

    def test_new_revision_cannot_use_prior_commission(self):
        self.start("live")
        with self.short_report_timeout():
            result = self.replay(
                [("01.01", 20, 98, 20, "0.15"), ("01.02", 20, 99, 20, None)],
                price=Decimal("99"),
            )
        self.assertEqual(result["status"], "reconcile_required")
        self.assertEqual(self.booked(), [])

    def test_duplicate_cumulative_quantity_is_not_a_full_fill(self):
        self.start("paper")
        receipt = self.replay(
            [
                ("01.01", 10, 99, 10, "0.1"),
                ("02.01", 10, 100, 10, "0.1"),
            ],
            zone="UTC",
        )
        self.assertEqual(receipt["status"], "reconcile_required")
        self.assertEqual(self.booked(), [])

    def disconnected(self, channel, partial=None):
        f = self.start(channel)
        f.partial = partial
        f.drop = True
        first = f.run_once(channel, self.permit)
        self.assertEqual(first["status"], "reconcile_required")
        f.drop = False
        f.now += fixtures.SECOND
        f.publish()
        return f

    def test_execution_only_recovery_does_not_resend(self):
        f = self.disconnected("live")
        f.completed.clear()
        recovered = f.run_once("live", f.permit("live"))
        self.assertEqual(
            (recovered["status"], recovered["held"]), ("holding", 20), recovered
        )
        self.assertEqual(recovered["last_order"]["filled"], 20)
        self.assertEqual(len(f.messages), 1)
        self.assertEqual(len(self.booked()), 1)

    def test_missing_completed_quantity_uses_full_evidence(self):
        f = self.disconnected("paper")
        del f.completed[0][1].filledQuantity
        result = f.run_once("paper", f.permit("paper"))
        self.assertEqual(
            (result["held"], result["last_order"]["status"]), (20, "filled")
        )
        self.assertEqual(len(f.messages), 1)

    def test_bare_broker_local_time_never_inherits_read_only_gateway_zone(self):
        f = self.disconnected("paper")
        execution, _ = f.fills[0]
        execution.time = execution.time.replace("-", "  ")
        result = f.run_once("paper", f.permit("paper"))
        self.assertEqual(result["status"], "reconcile_required")
        self.assertEqual(self.booked(), [])
        self.assertEqual(len(f.messages), 1)

    def test_missing_completed_response_can_only_use_a_complete_snapshot(self):
        f = self.disconnected("live")
        with (
            patch.object(self.transport, "reqCompletedOrders", lambda *args: None),
            self.short_report_timeout(),
        ):
            result = f.run_once("live", f.permit("live"))
        self.assertEqual((result["held"], result["last_order"]["filled"]), (20, 20))
        self.assertEqual(len(f.messages), 1)

    def test_conflicting_completed_order_blocks_even_with_all_reports(self):
        f = self.disconnected("live")
        f.completed[0][1].permId = f.fills[0][0].permId + 1
        result = f.run_once("live", f.permit("live"))
        self.assertEqual(result["status"], "reconcile_required")
        self.assertEqual(self.booked(), [])
        self.assertEqual(len(f.messages), 1)

    def test_corrected_already_posted_partial_execution_is_not_charged_twice(self):
        f = self.disconnected("live")
        first, fee = f.fills[0]
        key = "0000abcd.0000abcd.01.01"
        f.coordinator.handle_broker_fill(
            self.alias,
            fixtures.BrokerFillFact(
                key,
                fixtures.SYMBOL,
                "buy",
                10,
                "99",
                (f.now - fixtures.SECOND) // 10**6,
                "0.15",
                first.orderRef,
                f"ib-{first.permId}",
            ),
        )
        first.execId = fee.execId = "0000abcd.0000abcd.01.02"
        first.shares = Decimal(10)
        second, second_fee = copy(first), copy(fee)
        second.execId = second_fee.execId = "0000abcd.0000abcd.02.01"
        f.fills.append((second, second_fee))
        result = f.run_once("live", f.permit("live"))
        self.assertEqual(result["status"], "reconcile_required", result)
        self.assertEqual(self.booked(), [("01.01", 10, 99, Decimal("0.15"))])
        self.assertEqual(len(f.messages), 1)

    def test_partial_execution_without_terminal_evidence_keeps_reservation(self):
        f = self.disconnected("paper", Decimal(7))
        f.completed.clear()
        for _ in range(2):
            receipt = f.run_once("paper", f.permit("paper"))
            self.assertEqual(receipt["status"], "reconcile_required")
            self.assertTrue(
                f.coordinator.list_parent_orders(self.alias, active_only=True)
            )
        self.assertEqual(len(f.messages), 1)
        self.assertEqual(self.booked(), [])

    def test_empty_history_never_infers_cancellation_from_flat_positions(self):
        f = self.disconnected("live")
        f.completed.clear()
        f.positions.clear()
        f.fills.clear()
        with patch.object(
            self.transport,
            "reqExecutions",
            autospec=True,
            side_effect=self.transport.reqExecutions,
        ) as query:
            receipt = f.run_once("live", f.permit("live"))
        self.assertEqual(query.call_count, 1)
        self.assertEqual(receipt["status"], "reconcile_required")
        self.assertEqual(len(f.messages), 1)
        self.assertEqual(self.booked(), [])

    def test_zero_cancel_is_terminal_and_survives_next_cycle(self):
        f = self.start("paper")
        f.partial = Decimal(0)
        receipt = f.run_once("paper", self.permit)
        self.assertEqual(receipt["status"], "cancelled")
        next_tick = f.run_once("paper", self.permit)
        self.assertEqual(next_tick["last_order"], receipt["last_order"])
        self.assertEqual(
            next_tick["last_order"],
            dict(
                status="cancelled", side="buy", requested=20, filled=0, at_ns=str(f.now)
            ),
        )
        self.assertEqual(len(f.messages), 1)


class ExecutionClock(unittest.TestCase):
    def test_zoned_local_and_utc_match_exactly(self):
        expected = (
            int(datetime(2025, 11, 28, 14, 30, 1, tzinfo=timezone.utc).timestamp())
            * 1000
        )
        for stamp in [
            "20251128-14:30:01",
            "20251128  22:30:01 Asia/Shanghai",
            "20251128 09:30:01 US/Eastern",
        ]:
            self.assertEqual(_fill_ms(stamp), expected)

    def test_invalid_missing_nonexistent_or_ambiguous_zone_fails_closed(self):
        for stamp in [
            "20251128 14:30:01",
            "20251128 14:30:01 Bad/Zone",
            "20251102 01:30:00 America/New_York",
            "20250309 02:30:00 US/Eastern",
        ]:
            with self.subTest(stamp=stamp), self.assertRaises(Halt):
                _fill_ms(stamp)
