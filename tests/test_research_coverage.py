"""Local synthetic, point-in-time coverage tests. No account or market access."""

from copy import deepcopy
from datetime import date
from decimal import localcontext
from io import BytesIO, FileIO, StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
import unittest
from unittest.mock import Mock, patch

from fertile_finance.core.market_protocol import Event
from fertile_finance.core.research_plan import digest, encode
from fertile_finance.data_layer.history_archive import Receipt
from fertile_finance.data_layer.history_partitions import (
    MINUTE,
    Partition,
    Series,
    pack,
    sessions,
)
from fertile_finance.domain.research_coverage import (
    audit_prints,
    match_evidence,
    resample,
    seat_plan,
)
from fertile_finance.domain.research_inventory import (
    inspect_inventory,
    instrument_at,
    relationships_at,
)
from fertile_finance.runtime.research import coverage

DAY = date(2024, 11, 29)
(EARLY,) = sessions(DAY, DAY)
S = Series("synthetic", "underlying", "bars.1m", "synthetic", "v1", None, "native")
PART = Partition(S, "DEMO.XNYS", EARLY)


def event(i=1, *, day=EARLY, late=0, price="2", size="1", **fields):
    close = day.opens + i * MINUTE
    data = dict(
        schema_version="1.0",
        source=S.source,
        product=S.product,
        channel=S.channel,
        instrument_id=PART.instrument,
        venue="XNYS",
        asset_kind="stock",
        license=S.license,
        kind="bar_closed",
        epoch="1",
        seq=str(i),
        revision="0",
        cursor=str(i),
        receive_ts=str(close),
        exchange_ts=str(close),
        first_available_ts=str(close + late),
        payload=dict(
            open_ts=str(close - MINUTE),
            open=price,
            high="9",
            low="1",
            close=price,
            volume=size,
        ),
    )
    return Event.from_dict(dict(data, **fields))


def native(seq=1, **trade) -> dict:
    minute = 571 * 60_000
    stamp = EARLY.opens + MINUTE
    fields = dict(
        sequence=seq,
        condition=18,
        exchange=4,
        quote_status="paired",
        correction=False,
        root="DEMO",
        expiry=str(DAY),
        right="C",
        strike_millis=12500,
        ms_of_day=minute,
        size="1",
        price="1.2",
        bid="1",
        ask="1.3",
        bid_size="1",
        ask_size="1",
        stream_start_ns=stamp - 100,
        trade_order=3,
        quote_order=2,
        quote_ts=str(stamp),
        received_ns=str(stamp + 10),
    )
    return dict(
        source="thetadata",
        product="options",
        channel="option.trade_quote",
        license="synthetic",
        first_available_ts=str(stamp + 10),
        exchange_ts=str(stamp),
        instrument_id="DEMO",
        contract=f"DEMO:{DAY}:12500:C",
        payload=dict(fields, **trade),
    )


def roster() -> dict:
    return dict(
        id="sample",
        asset_kind="stock",
        market="demo",
        industry="test",
        calendar="XNYS",
        history=[
            dict(
                action="list",
                instrument=PART.instrument,
                effective=str(DAY),
                available_ns=str(EARLY.opens),
            )
        ],
    )


def manifest(receipt=None) -> dict:
    receipt = receipt or Receipt(PART.key, "a" * 64, 120, 210, EARLY.closes)
    return dict(
        schema="fertile.finance/coverage/v1",
        revision=1,
        previous=None,
        as_of_ns=str(EARLY.closes),
        start=str(DAY),
        end=str(DAY),
        links=[],
        assets=[roster()],
        series=[
            dict(
                asset="sample",
                source=S.source,
                product=S.product,
                channel=S.channel,
                license=S.license,
                version=S.version,
                basis=S.basis,
                receipts=[vars(receipt)],
            )
        ],
    )


def approval(body, scope="local", **changes) -> dict:
    grant = dict(
        record_local=True,
        derive_non_display=True,
        cross_device=False,
        hosted=False,
        expires_ns=str(time_ns() + 1_000 * MINUTE),
    )
    return dict(
        scope=scope,
        manifest_sha256=digest(encode(body)),
        grants={S.identity: dict(grant, **changes)},
    )


class Aggregations(unittest.TestCase):
    def test_intraday_continuity_and_separate_sparse_sessions(self):
        for change in (
            event(2, seq="1", epoch="2"),
            event(2, seq="1"),
            event(2, seq="3"),
            event(3, seq="1"),
            event(3, seq="2", epoch="2"),
            event(3, seq="4"),
        ):
            with self.assertRaises(ValueError):
                resample([event(), change], DAY, DAY, as_of_ns=EARLY.closes, period=3)
        for seq in ("2", "3"):
            missing = EARLY.opens + 2 * MINUTE
            rows = [event(asset_kind="option"), event(3, asset_kind="option", seq=seq)]
            result = resample(
                rows,
                DAY,
                DAY,
                as_of_ns=EARLY.closes,
                period=3,
                empty_minutes={missing: missing},
            )
            self.assertEqual(result[0]["bar"]["volume"], "2")
            unknown = resample(rows, DAY, DAY, as_of_ns=EARLY.closes, period=3)
            self.assertEqual(unknown[0]["missing"], 1)
            self.assertIsNone(unknown[0]["bar"])
        monday = date(2024, 12, 2)
        (later,) = sessions(monday, monday)
        joined = resample(
            [event(), event(day=later, epoch="2")],
            DAY,
            monday,
            as_of_ns=later.opens + MINUTE,
            period=1,
        )
        self.assertEqual(joined[-1]["bar"]["volume"], "1")

    def test_warmups_partial_ohlcv_and_late_turnover(self):
        end = EARLY.opens + 2 * MINUTE
        rows = [event(price="2"), event(2, price="4", size="3")]

        def compute(at, **kwargs):
            return resample(rows, DAY, DAY, period=2, as_of_ns=at, **kwargs)

        self.assertEqual(compute(end - 1), [])
        with localcontext() as ctx:
            ctx.prec = 2
            (bucket,) = compute(
                end, turnover={end - MINUTE: ("2", end - 2), end: ("12", end)}
            )
        self.assertEqual(
            bucket["bar"],
            dict(
                open="2",
                high="9",
                low="1",
                close="4",
                volume="4",
                vwap="3.5000000000000000",
                vwap_basis="turnover",
            ),
        )
        (late,) = compute(end, turnover={end: ("12", end + 1)})
        self.assertEqual(late["bar"]["vwap_basis"], "estimated_hlc3")
        with self.assertRaises(ValueError):
            compute(end, turnover={end: ("36.000001", end)})
        rows[1] = event(2, late=2)
        (gap,) = compute(end)
        self.assertIsNone(gap["bar"])
        self.assertEqual((gap["missing"], gap["no_trade"]), (1, 0))
        self.assertEqual(compute(end + 2)[0]["available_ns"], str(end + 2))

    def test_sparse_option_minutes_cannot_imply_no_trade(self):
        close = EARLY.opens + 2 * MINUTE
        one = [event(asset_kind="option")]
        (partial,) = resample(one, DAY, DAY, as_of_ns=close, period=2)
        self.assertEqual(partial["missing"], 1)
        self.assertIsNone(partial["bar"])
        (full,) = resample(
            one, DAY, DAY, as_of_ns=close, period=2, empty_minutes={close: close}
        )
        self.assertEqual((full["no_trade"], full["bar"]["volume"]), (1, "1"))
        with self.assertRaises(ValueError):
            resample(
                one,
                DAY,
                DAY,
                as_of_ns=close,
                period=2,
                empty_minutes={close - MINUTE: close},
            )

    def test_index_never_invents_volume_and_stream_mismatch_fails(self):
        at = EARLY.opens + MINUTE
        (row,) = resample(
            [event(asset_kind="index", size="0")], DAY, DAY, period=1, as_of_ns=at
        )
        self.assertIsNone(row["bar"]["volume"])
        self.assertIsNone(row["bar"]["vwap"])
        for second in (
            event(),
            event(2, source="other"),
            event(2, license="other"),
            event(2, late=-1),
        ):
            with self.assertRaises(ValueError):
                resample([event(), second], DAY, DAY, period=1, as_of_ns=EARLY.closes)
        with self.assertRaises(ValueError):
            resample([event()], DAY, DAY, period=True, as_of_ns=EARLY.closes)

    def test_real_dst_shift_and_half_day_group_boundaries(self):
        friday, monday = sessions(date(2024, 3, 8), date(2024, 3, 11))
        self.assertEqual(monday.opens - friday.opens, 71 * 60 * MINUTE)
        self.assertEqual(
            resample([], DAY, DAY, as_of_ns=EARLY.closes, period="week"), []
        )
        (week,) = resample(
            [], date(2024, 11, 25), DAY, as_of_ns=EARLY.closes, period="week"
        )
        self.assertEqual(week["missing"], 390 * 3 + 210)
        (month,) = resample(
            [], date(2024, 11, 1), DAY, as_of_ns=EARLY.closes, period="month"
        )
        self.assertEqual(month["missing"], 390 * 19 + 210)
        self.assertIsNone(month["bar"])
        self.assertEqual(
            resample([], DAY, DAY, as_of_ns=EARLY.closes, period=60)[-1]["missing"], 30
        )


class Tape(unittest.TestCase):
    def inspect(self, *items, stamp=EARLY.closes):
        return audit_prints(
            items,
            EARLY,
            symbol="DEMO",
            license_id="synthetic",
            as_of_ns=stamp,
            interruptions=1,
        )

    def test_late_duplicate_invalid_and_correction(self):
        old = str(EARLY.opens)
        missing = dict(
            quote_status="missing",
            quote_ts=None,
            bid=None,
            ask=None,
            bid_size=None,
            ask_size=None,
        )
        result = self.inspect(
            native(),
            native(),
            native(2, quote_ts=old),
            native(3, **missing),
            native(4, correction=True, condition=40),
            native(5, quote_status="incomplete", ask_size=None),
            native(6, bid="1.4"),
        )
        self.assertEqual(
            result["classification"],
            dict(
                paired=1,
                duplicate=1,
                stale=1,
                missing=1,
                correction=1,
                incomplete=1,
                invalid_quote=1,
            ),
        )
        self.assertEqual(result["trades"], 6)
        self.assertEqual(result["oldest_quote_ms"], 60000)
        self.assertEqual(result["continuous_quotes"], "unverified")
        self.assertEqual(result["interruptions"], 1)
        self.assertEqual(
            self.inspect(native(), stamp=EARLY.opens + MINUTE)["trades"], 0
        )

    def test_lookahead_and_identity_conflicts(self):
        for invalid in (
            native(quote_ts=str(EARLY.opens + MINUTE + 1_000_000)),
            native(quote_order=4),
            native(quote_order=True),
            native(correction=True),
            native(stream_start_ns=EARLY.closes),
            native(quote_status="missing"),
            dict(native(), license="other"),
        ):
            with self.assertRaises(ValueError):
                self.inspect(invalid)
        with self.assertRaises(ValueError):
            self.inspect(native(), native(price="1.3"))
        old = native()
        for name in ("quote_order", "trade_order", "stream_start_ns"):
            del old["payload"][name]
        self.assertEqual(self.inspect(old)["classification"], {"order_unknown": 1})

    def test_native_archive_projection_never_claims_quote_continuity(self):
        base = Path(self.enterContext(TemporaryDirectory())).resolve()
        series = Series(
            "thetadata",
            "options",
            "option.trade_quote",
            "synthetic",
            "v1",
            None,
            "native",
        )
        part = Partition(series, "DEMO", EARLY)

        def packed(*items):
            source = BytesIO(b"".join(encode(row) + b"\n" for row in items))
            path = base / "out"
            with FileIO(path, "xb") as out:
                n, t = pack(source, part, out, EARLY.closes)
            path.chmod(0o600)
            receipt = Receipt(
                part.key, digest(path.read_bytes()), path.stat().st_size, n, t
            )
            path.rename(base / receipt.object)
            return receipt

        valid = packed(native())
        body = manifest(valid)
        body["assets"][0]["asset_kind"] = "option"
        body["assets"][0]["history"][0]["instrument"] = "DEMO"
        body["series"][0].update(
            source=series.source, product=series.product, channel=series.channel
        )
        grant = approval(body)
        grant["grants"][series.identity] = grant["grants"].pop(S.identity)
        result = inspect_inventory(
            body,
            grant,
            now_ns=time_ns(),
            verify_object=lambda p, r, k: coverage._object(base, p, r, k),
        )
        self.assertEqual(
            coverage.summary(result),
            dict(status="review", coverage_bps=10000, issues=["option_scope"]),
        )
        self.assertFalse(
            coverage._object(base, part, packed(native(), native()), "option")
        )
        with self.assertRaises(ValueError):
            coverage._object(base, part, packed(native(quote_order=4)), "option")


class Seats(unittest.TestCase):
    def preview(self, **kwargs):
        data: dict = dict(
            ceiling=5,
            external=1,
            reserve=1,
            requests=[
                (8, "dynamic"),
                (1, "holding"),
                (2, "reference"),
                (2, "candidate"),
                (9, "dynamic"),
            ],
            active=[7, 8, 9],
            cooldown={},
            as_of_ns=EARLY.closes,
            retry_ns=0,
            single_owner=True,
        )
        return seat_plan(**dict(data, **kwargs))

    def test_holding_protection_uses_real_capacity_and_confirmed_releases(self):
        self.assertEqual(
            self.preview(),
            dict(
                blocked=False, keep=[8], release=[7, 9], add=[], protection_gap=[1, 2]
            ),
        )
        self.assertEqual(self.preview(active=[8])["add"], [1, 2])
        self.assertEqual(self.preview(active=[])["add"], [1, 2, 8])
        self.assertEqual(self.preview(active=[], rotation=1)["add"], [1, 2, 9])
        self.assertEqual(
            self.preview(active=[], cooldown={8: EARLY.closes + 1})["add"], [1, 2, 9]
        )
        for data in (
            dict(ceiling=3),
            dict(ceiling=1, requests=[]),
            dict(single_owner=False),
            dict(retry_ns=EARLY.closes + 1),
            dict(cooldown={2: EARLY.closes + 1}),
        ):
            result = self.preview(**data)
            self.assertTrue(result["blocked"])
            self.assertEqual((result["add"], result["release"]), ([], []))
        for bad in (
            dict(requests=[(False, "holding")]),
            dict(active=[1, True]),
            dict(external=-1),
        ):
            with self.assertRaises(ValueError):
                self.preview(**bad)


class Inventory(unittest.TestCase):
    def inspect(self, body, *, before=None):
        return inspect_inventory(
            body,
            approval(body),
            now_ns=time_ns(),
            previous=before,
            verify_object=lambda *_: True,
        )

    def test_weekend_does_not_manufacture_a_missing_session(self):
        body = manifest()
        body["series"][0]["receipts"] = []
        body.update(start="2024-11-30", end="2024-12-01")
        result = self.inspect(body)
        self.assertEqual(
            coverage.summary(result),
            dict(status="unknown", coverage_bps=None, issues=["no_observation"]),
        )
        self.assertEqual(result["gaps"], [])
        self.assertEqual(
            resample(
                [], date(2024, 11, 30), date(2024, 12, 1), period=1, as_of_ns=time_ns()
            ),
            [],
        )

    def test_as_of_rename_and_delisting(self):
        body = manifest()
        item = body["assets"][0]
        nxt = sessions(date(2024, 12, 2), date(2024, 12, 3))
        item["history"].extend(
            [
                dict(
                    action="rename",
                    instrument="FUT.XNYS",
                    effective=str(nxt[0].day),
                    available_ns=str(nxt[0].closes),
                ),
                dict(
                    action="delist",
                    instrument=None,
                    effective=str(nxt[1].day),
                    available_ns=str(nxt[1].opens),
                ),
            ]
        )
        self.assertEqual(instrument_at(item, EARLY), PART.instrument)
        self.assertEqual(instrument_at(item, nxt[0]), "FUT.XNYS")
        self.assertIsNone(instrument_at(item, nxt[1]))
        late = deepcopy(item)
        late["history"][1]["available_ns"] = str(nxt[0].closes + 1)
        self.assertEqual(instrument_at(late, nxt[0]), PART.instrument)
        related = dict(item, id="other")
        members = dict(sample=item, other=related)
        rel = dict(
            source="sample",
            target="other",
            kind="member",
            effective=str(DAY),
            active=True,
            available_ns=str(EARLY.closes + 1),
        )
        self.assertEqual(relationships_at([rel], members, EARLY), [])
        self.assertEqual(
            relationships_at(
                [rel, dict(rel, kind="proxy"), dict(rel, kind="direct")],
                members,
                nxt[0],
            ),
            [("sample", "other", s) for s in ("direct", "member", "proxy")],
        )
        self.assertEqual(relationships_at([rel], members, nxt[1]), [])
        body.update(end=str(nxt[-1].day), as_of_ns=str(nxt[-1].closes))
        result = self.inspect(body)
        self.assertEqual((result["expected"], result["verified"]), (2, 1))
        (gap,) = result["gaps"]
        self.assertEqual(
            (gap["asset"], gap["series"], gap["reason"]),
            ("sample", S.identity, "missing"),
        )
        self.assertEqual(
            coverage.summary(result),
            dict(status="review", coverage_bps=5000, issues=["missing"]),
        )

    def test_permissions_checked_before_open_and_same_inputs_need_distinct_uses(self):
        body = manifest()
        opener = Mock()
        for terms in (
            approval(body, record_local=False),
            approval(body, scope="hosted", cross_device=True),
            approval(body, scope="hosted", hosted=True),
            approval(body, scope="cross_device"),
            approval(body, derive_non_display=False),
            approval(body, expires_ns=str(EARLY.closes)),
        ):
            result = inspect_inventory(
                body, terms, now_ns=time_ns(), verify_object=opener
            )
            self.assertEqual(coverage.summary(result)["status"], "blocked")
        opener.assert_not_called()
        with self.assertRaises(ValueError):
            inspect_inventory(
                body, approval(body, backup_personal_drive=True), now_ns=time_ns()
            )
        with self.assertRaises(PermissionError):
            inspect_inventory(
                dict(body, command="other"), approval(body), now_ns=time_ns()
            )

    def test_cross_kind_collision_is_rejected_in_both_orders_before_opening(self):
        for position in (0, 1):
            for version in ("v1", "v2"):
                body = manifest()
                body["assets"].append(dict(roster(), id="other", asset_kind="etf"))
                body["series"].insert(
                    position,
                    dict(
                        body["series"][0], asset="other", version=version, receipts=[]
                    ),
                )
                opener = Mock()
                with self.assertRaises(ValueError):
                    inspect_inventory(
                        body, approval(body), now_ns=time_ns(), verify_object=opener
                    )
                opener.assert_not_called()

    def test_reappearing_partition_needs_complete_immutable_chain(self):
        first = manifest()
        gap = manifest()
        gap.update(revision=2, previous=digest(encode(first)))
        gap["series"][0]["receipts"] = []
        later = manifest()
        later.update(revision=3, previous=digest(encode(gap)))
        verify = Mock(return_value=True)

        def inspect(body, ancestors):
            return inspect_inventory(
                body,
                approval(body),
                now_ns=time_ns(),
                previous=gap,
                ancestors=ancestors,
                verify_object=verify,
            )

        with self.assertRaises(ValueError):
            inspect(later, ())
        with self.assertRaises(ValueError):
            inspect(later, (dict(first, series=[]),))
        changed = deepcopy(later)
        changed["series"][0]["receipts"][0]["sha256"] = "d" * 64
        with self.assertRaises(ValueError):
            inspect(changed, (first,))
        verify.assert_not_called()
        restored = inspect(later, (first,))
        self.assertEqual(restored["added"], [])
        self.assertEqual(coverage.summary(restored)["status"], "ready")

    def test_history_bound_revisions_and_no_false_completeness(self):
        old = manifest()
        self.assertEqual(len(self.inspect(old)["added"]), 1)
        body = deepcopy(old)
        body.update(revision=2, previous=digest(encode(old)))
        result = self.inspect(body, before=old)
        self.assertEqual(result["added"], [])
        with self.assertRaises(ValueError):
            self.inspect(body)
        for changes in (
            dict(previous="e" * 64),
            dict(revision=3),
            dict(assets=[]),
            dict(command="other"),
            dict(revision=True),
        ):
            with self.assertRaises(ValueError):
                self.inspect(dict(body, **changes), before=old)
        item = body["series"][0]["receipts"][0]
        item["sha256"] = "b" * 64
        with self.assertRaises(ValueError):
            self.inspect(body, before=old)
        body = manifest()
        body["series"][0]["receipts"][0]["available"] = EARLY.closes + 1
        self.assertEqual(self.inspect(body)["issues"], ["not_visible"])
        body["series"][0]["receipts"] = []
        self.assertEqual(self.inspect(body)["issues"], ["missing"])
        body["as_of_ns"] = str(EARLY.closes - 1)
        self.assertEqual(coverage.summary(self.inspect(body))["status"], "unknown")
        body = manifest()
        body["series"][0]["receipts"][0]["rows"] = 209
        self.assertEqual(self.inspect(body)["issues"], ["incomplete"])
        with self.assertRaises(ValueError):
            self.inspect(dict(body, series=body["series"] * 2))

    def test_private_check_does_not_read_unverified_files_or_print_details(self):
        base = Path(self.enterContext(TemporaryDirectory())).resolve()
        blob = base / "sample"
        stream = BytesIO(
            b"".join(event(i).to_json().encode() + b"\n" for i in range(1, 211))
        )
        with FileIO(blob, "xb") as out:
            n, first = pack(stream, PART, out, EARLY.closes)
        blob.chmod(0o600)
        receipt = Receipt(
            PART.key, digest(blob.read_bytes()), blob.stat().st_size, n, first
        )
        obj = blob.rename(base / receipt.object)
        body = manifest(receipt)

        def write(name, value):
            path = base / name
            path.write_bytes(encode(value))
            path.chmod(0o600)
            return path

        spec, permit = write("inventory", body), write("policy", approval(body))
        result = coverage.check(spec, permit, objects=base)
        self.assertEqual(
            coverage.summary(result),
            dict(status="ready", coverage_bps=10000, issues=[]),
        )
        weekly = base / "weekly" / "coverage-1.json"
        with (
            patch(
                "sys.argv",
                [
                    "coverage",
                    "check",
                    "--manifest",
                    str(spec),
                    "--approval",
                    str(permit),
                    "--objects",
                    str(base),
                    "--weekly",
                    str(weekly),
                ],
            ),
            patch("sys.stdout", new_callable=StringIO) as out,
        ):
            self.assertEqual(coverage.main(), 0)
        private_record = json.loads(weekly.read_bytes())
        self.assertEqual(
            private_record,
            dict(
                expected=1,
                verified=1,
                issues=[],
                as_of_ns=str(EARLY.closes),
                summary_ref=digest(encode(body)),
            ),
        )
        self.assertEqual(coverage.summary(private_record), json.loads(out.getvalue()))
        self.assertEqual(weekly.stat().st_mode & 0o777, 0o600)
        from fertile_finance.runtime.research import reporting
        from fertile_finance.runtime.research.storage import Local

        def week_status(start):
            return reporting.weekly(
                Local(base / "node"),
                start=start,
                end=start + 60,
                cadence=60,
                paper=[],
                coverage=weekly,
            )["coverage"]

        self.assertEqual(week_status(EARLY.closes // 1_000_000_000), "ready")
        self.assertEqual(week_status(0), "unknown")
        # A fully readable replacement with the very same partition key
        # cannot pass merely because an intermediate manifest omitted it.
        middle = manifest()
        middle.update(revision=2, previous=digest(encode(body)))
        middle["series"][0]["receipts"] = []
        second = write("second", middle)
        stream = BytesIO(
            b"".join(
                event(i, price="3").to_json().encode() + b"\n" for i in range(1, 211)
            )
        )
        with FileIO(blob, "xb") as out:
            n, t = pack(stream, PART, out, EARLY.closes)
        blob.chmod(0o600)
        changed = Receipt(
            PART.key, digest(blob.read_bytes()), blob.stat().st_size, n, t
        )
        blob.rename(base / changed.object)
        self.assertNotEqual(changed.sha256, receipt.sha256)
        self.assertTrue(coverage._object(base, PART, changed, "stock"))
        for key, item in (("changed", changed), ("restored", receipt)):
            third = manifest(item)
            third.update(revision=3, previous=digest(encode(middle)))
            argv = [
                "coverage",
                "check",
                "--manifest",
                str(write(key, third)),
                "--approval",
                str(write(key + "-policy", approval(third))),
                "--objects",
                str(base),
                "--previous",
                str(second),
                "--previous",
                str(spec),
            ]
            with (
                patch("sys.argv", argv),
                patch("sys.stdout", new_callable=StringIO) as log,
            ):
                self.assertEqual(coverage.main(), 2 if key == "changed" else 0)
                self.assertEqual(
                    json.loads(log.getvalue())["status"],
                    "blocked" if key == "changed" else "ready",
                )
        with self.assertRaises(ValueError):
            coverage._weekly(weekly, dict(result, verified=0))
        self.assertEqual(coverage.check(spec, permit)["issues"], ["unverified"])
        snapshot = write(
            "seats",
            dict(
                ceiling=4,
                external=2,
                reserve=1,
                requests=[[1, "holding"], [2, "reference"]],
                active=[],
                cooldown=[],
                as_of_ns=str(time_ns()),
                expires_ns=str(time_ns() + MINUTE),
                retry_ns="0",
                single_owner=True,
            ),
        )
        self.assertEqual(
            coverage.summary(
                coverage.check(spec, permit, objects=base, seats=snapshot)
            )["status"],
            "blocked",
        )
        obj.write_bytes(b"bad")
        self.assertEqual(
            coverage.check(spec, permit, objects=base)["issues"], ["unverified"]
        )
        permit.write_bytes(b'{"permissions":"private","permissions":"other"}')
        with (
            patch(
                "sys.argv",
                [
                    "coverage",
                    "check",
                    "--manifest",
                    str(spec),
                    "--approval",
                    str(permit),
                ],
            ),
            patch("sys.stdout", new_callable=StringIO) as output,
        ):
            self.assertEqual(coverage.main(), 2)
        self.assertEqual(
            json.loads(output.getvalue()),
            dict(status="blocked", error="coverage_check_failed"),
        )
        self.assertEqual(
            coverage.summary(), dict(status="unknown", coverage_bps=None, issues=[])
        )
        with self.assertRaises(ValueError):
            coverage.summary(dict(result, issues=["private"]))

    def test_isolated_drill(self):
        result = coverage.drill()
        self.assertEqual(result["source"], "synthetic")
        self.assertEqual(result["passed"], result["total"])

    def test_weekly_evidence_requires_known_fields_and_in_window_timestamp(self):
        packet = dict(
            expected=1,
            verified=1,
            issues=[],
            as_of_ns=str(EARLY.closes),
            summary_ref="c" * 64,
        )
        start = EARLY.closes // 1_000_000_000

        def read(obj):
            return coverage.summary(obj, start=start, end=start + 1)

        self.assertEqual(read(packet)["status"], "ready")
        self.assertEqual(
            read(dict(packet, as_of_ns=str(EARLY.closes + 999_999_999)))["status"],
            "ready",
        )
        for other in (
            dict(packet, as_of_ns=str(EARLY.closes - 1)),
            dict(packet, as_of_ns=str(EARLY.closes + 1_000_000_000)),
            {k: v for k, v in packet.items() if k != "as_of_ns"},
            {k: v for k, v in packet.items() if k != "summary_ref"},
            dict(expected=1, verified=1, issues=[]),
            None,
        ):
            self.assertEqual(read(other), coverage.summary())
        for other in (
            dict(packet, raw=True),
            dict(packet, added=[]),
            dict(packet, summary_ref="bad"),
        ):
            with self.assertRaises(ValueError):
                read(other)
        with self.assertRaises(ValueError):
            coverage.summary(packet, start=start, end=start)


class Binding(unittest.TestCase):
    def test_match_actual_compiler_against_independent_report(self):
        from test_minute_roles import template
        from test_minute_library import compile_paper

        data = template()
        preview = compile_paper(encode(data))
        meta = preview["strategy"]
        run = data["evidence"]["backtests"][0]
        original = encode(
            dict(
                strategy_sha256=meta["content_sha256"], run=run, details_sha256="e" * 64
            )
        )
        request: dict = dict(
            apiVersion="fertile.finance/paper-binding/v1",
            kind="PaperBinding",
            id=meta["id"],
            version=meta["version"],
            instruments=run["instruments"],
            backtest_id=run["id"],
            strategy_sha256=meta["content_sha256"],
        )

        def evaluate(change, report=original, data_sha256=run["data_sha256"]):
            return match_evidence(
                preview,
                dict(request, **change),
                data_sha256=data_sha256,
                details_sha256="e" * 64,
                report=report,
                report_sha256=digest(report),
            )

        self.assertEqual(evaluate({}), "synthetic")
        self.assertEqual(evaluate(dict(version="9.9.9")), "version_mismatch")
        self.assertEqual(
            evaluate(
                dict(instruments=dict(request["instruments"], benchmark="NEW.ARCA"))
            ),
            "role_mismatch",
        )
        self.assertEqual(evaluate(dict(backtest_id=None)), "missing_record")
        self.assertEqual(evaluate({}, data_sha256="f" * 64), "data_or_spec_mismatch")
        self.assertEqual(
            evaluate(
                {},
                report=encode(
                    dict(
                        strategy_sha256=meta["content_sha256"],
                        run=dict(run, kind="historical"),
                        details_sha256="e" * 64,
                    )
                ),
            ),
            "report_mismatch",
        )

    def test_match_cli_rehashes_both_private_artifacts(self):
        from test_minute_roles import template
        from test_minute_library import compile_paper

        base = Path(self.enterContext(TemporaryDirectory())).resolve()
        spec = template()
        run = spec["evidence"]["backtests"][0]
        # The declaration is tested with generated bytes, not a historical run.
        data = b"generated-input-manifest"
        details = b"generated-details"
        run.update(data_sha256=digest(data), kind="historical")
        meta = compile_paper(encode(spec))["strategy"]
        report = encode(
            dict(
                strategy_sha256=meta["content_sha256"],
                details_sha256=digest(details),
                run=run,
            )
        )
        approval = dict(
            data_sha256=digest(data),
            report_sha256=digest(report),
            review_local=True,
            expires_ns=str(time_ns() + MINUTE),
        )
        binding = dict(
            apiVersion="fertile.finance/paper-binding/v1",
            kind="PaperBinding",
            id=meta["id"],
            version=meta["version"],
            instruments=run["instruments"],
            backtest_id=run["id"],
            strategy_sha256=meta["content_sha256"],
        )
        argv = ["coverage", "match"]
        for name, value in (
            ("template", encode(spec)),
            ("report", report),
            ("binding", encode(binding)),
            ("proof", encode(approval)),
            ("details", details),
            ("data", data),
        ):
            path = base / name
            path.write_bytes(value)
            path.chmod(0o600)
            argv.extend(["--" + name, str(path)])

        def match(code):
            with (
                patch("sys.argv", argv),
                patch("sys.stdout", new_callable=StringIO) as log,
            ):
                self.assertEqual(coverage.main(), code)
                return json.loads(log.getvalue())

        self.assertEqual(match(0), {"evidence": "historical"})
        original = coverage.hashlib.file_digest
        for revoked_at in (data, details):
            calls = []

            def revoke(file, *args, **kwargs):
                result = original(file, *args, **kwargs)
                calls.append(result.hexdigest())
                if result.hexdigest() == digest(revoked_at):
                    (base / "proof").write_bytes(
                        encode(dict(approval, review_local=False))
                    )
                return result

            with (
                patch.object(coverage.hashlib, "file_digest", side_effect=revoke),
                patch.object(coverage, "_read", wraps=coverage._read) as read,
            ):
                self.assertEqual(match(2)["status"], "blocked")
                if revoked_at == data:
                    self.assertFalse(
                        any(
                            call.args[0] == base / "template"
                            for call in read.call_args_list
                        )
                    )
                    self.assertEqual(calls, [digest(data)])
            (base / "proof").write_bytes(encode(approval))
        (base / "details").write_bytes(b"tampered")
        self.assertEqual(match(1), {"evidence": "report_mismatch"})
        (base / "data").write_bytes(b"other")
        self.assertEqual(match(1), {"evidence": "data_or_spec_mismatch"})
        (base / "proof").write_bytes(encode(dict(approval, expires_ns="1")))
        self.assertEqual(match(2)["status"], "blocked")
