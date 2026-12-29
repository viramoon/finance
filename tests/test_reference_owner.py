"""Run the stdlib controller against an isolated synthetic read-only owner outbox."""

from contextlib import closing
from dataclasses import asdict
from pathlib import Path
import json
import sys
from tempfile import TemporaryDirectory
from unittest import TestCase
from typing import Any

if __name__ == "__main__":
    BASE = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(BASE / "python"), str(BASE / "tests")]

from market_examples import NOW, DAY, SECOND, future
from test_market_references import exchange, permit
from fertile_finance.core.contract_spec import Unverified, canonical
from fertile_finance.core.market_policy import POLICY_ID
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.runtime.reference_owner import refresh
from fertile_finance.runtime.reference_controller import Controller


def bootstrap(path: Path):
    spec = future()
    details, calendar = exchange(spec)
    values: dict[str, Any] = dict(
        schema="reference-evidence.v1",
        account="test",
        api="tws",
        observed_ns=NOW - 1,
        expires_ns=NOW + DAY,
        calendars={"ES": [calendar]},
        total=100,
        other_peak=1,
        monitoring_evidence="synthetic-empty",
        grants=[asdict(permit(spec, x)) for x in ("realtime", "monitor", "history")],
        history={
            "ibkr.42": dict(
                license_id="demo",
                listing="2026-01-02",
                permitted="2026-01-02",
                earliest="2026-01-02",
                requested="2026-12-28",
                last="2026-12-28",
                query_until=NOW + DAY,
                valid_until=NOW + DAY,
                include_expired=False,
            )
        },
    )
    intent = dict(
        schema="market-intent.v1",
        policy=POLICY_ID,
        account="test",
        api="tws",
        license="demo",
        lines=100,
        reserve=5,
        generation="demo-intent.v1",
        roots=["ES"],
    )
    assert refresh(path, intent, values, NOW)["review"] == {"ES": "waiting_details"}
    catalog = ContractCatalog(path)
    with closing(catalog.connect()) as db, db:
        db.execute(
            "INSERT INTO ib_details VALUES('ES',?,?)", (NOW, canonical([details]))
        )
        db.execute("INSERT INTO ib_line_snapshot VALUES(1,?,'one','[]')", (NOW,))
    report = refresh(path, intent, values, NOW + 1)
    return intent, values, report


class Owner(TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "contracts.sqlite"
        self.intent, self.values, self.report = bootstrap(self.path)
        self.catalog = ContractCatalog(self.path)

    def test_confirmed_and_reconnected_lines(self):
        self.assertEqual(
            (
                self.report["configured"],
                self.report["resolved"],
                self.report["licensed"],
            ),
            (1, 1, 1),
        )
        self.assertEqual(self.report["history"]["window"], 1)
        self.assertEqual(
            (self.report["counts"]["requested"], self.report["counts"]["realtime"]),
            (1, 0),
        )
        controller = Controller(self.catalog)
        (line,) = controller.current()["lines"]
        for i, (session, state, rt) in enumerate(
            [("one", "realtime", 1), ("two", "realtime", 0), ("two", "realtime", 1)]
        ):
            clock = NOW + (i + 1) * SECOND
            row = dict(
                identity=line["identity"],
                version=line["version"],
                con_id=str(line["con_id"]),
                state=state,
                session=session,
                at=clock,
            )
            with closing(self.catalog.connect()) as db, db:
                db.execute(
                    "UPDATE ib_line_snapshot SET observed_ns=?, session=?,body=?",
                    (clock, session, json.dumps([row])),
                )
            actual = refresh(self.path, self.intent, self.values, clock)
            self.assertEqual(actual["counts"]["realtime"], rt)
            self.assertEqual(len(controller.current()["lines"]), 1)
            self.assertFalse(actual["trade_enabled"])
        with self.assertRaises(Unverified):
            refresh(
                self.path, self.intent, self.values | {"account": "changed"}, clock + 1
            )
        actual = refresh(
            self.path,
            self.intent | {"disabled": True},
            self.values | {"positions": ["ibkr.42"]},
            clock + 2,
        )
        self.assertEqual(
            (actual["monitors"], len(controller.current()["lines"])), (1, 1)
        )
        self.assertFalse(controller.current()["roots"])
        self.assertFalse(controller.current()["history"])
        refresh(self.path, self.intent | {"disabled": True}, self.values, clock + 3)
        self.assertFalse(controller.current()["lines"])

    def test_denial_is_observed_after_removing_a_request(self):
        (line,) = Controller(self.catalog).current()["lines"]
        for i, (identifier, requested, denied) in enumerate(
            [("99", 1, 0), ("42", 0, 1)]
        ):
            clock = NOW + i + 10
            row = dict(
                identity=line["identity"],
                version=line["version"],
                con_id=identifier,
                state="denied",
                session="one",
                at=clock,
            )
            with closing(self.catalog.connect()) as db, db:
                db.execute(
                    "UPDATE ib_line_snapshot SET observed_ns=?,body=?",
                    (clock, json.dumps([row])),
                )
            got = refresh(self.path, self.intent, self.values, clock)
            self.assertEqual(got["counts"]["requested"], requested)
            self.assertEqual(got["counts"]["denied"], denied)
            self.assertEqual(got["counts"]["realtime_futures"], 0)
            self.assertFalse(got["target_futures_met"])

    def test_revoked_realtime_and_shortened_history(self):
        payload = self.values
        for grant in payload["grants"]:
            if grant["use"] == "realtime":
                grant["status"] = "denied"
        payload["history"]["ibkr.42"]["last"] = "2026-12-29"
        payload["history"]["ibkr.42"]["permitted"] = "2026-12-29"
        actual = refresh(self.path, self.intent, payload, NOW + 10)
        self.assertEqual(actual["counts"]["requested"], 0)
        (page,) = Controller(self.catalog).current()["history"]
        self.assertEqual((page["since"], page["until"]), ("2026-12-29", "2026-12-29"))
        payload["grants"] = []
        refresh(self.path, self.intent, payload, NOW + 11)
        self.assertFalse(Controller(self.catalog).current()["history"])

    def test_local_permission_outlives_the_page_but_not_a_revocation(self):
        with closing(self.catalog.connect()) as db, db:
            db.execute(
                "INSERT INTO history_receipts SELECT key,start,'complete','verified' FROM history_ranges"
            )
        report = refresh(self.path, self.intent, self.values, NOW + SECOND)
        self.assertEqual(report["history"]["window"], 0)
        with closing(self.catalog.connect()) as db:
            self.assertEqual(
                db.execute(
                    "SELECT name,source_id,first,last FROM owner_history JOIN market_head USING(generation)"
                ).fetchall(),
                [("ES-20270319", "42", "2026-12-28", "2026-12-28")],
            )
        refresh(self.path, self.intent, self.values | {"grants": []}, NOW + 2 * SECOND)
        with closing(self.catalog.connect()) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM owner_history").fetchone()[0], 0
            )

    def test_unchanged_heartbeat_does_not_copy_a_full_plan_indefinitely(self):
        for i in range(1, 9):
            refresh(self.path, self.intent, self.values, NOW + i * SECOND)
        with closing(self.catalog.connect()) as db:
            for table in ("market_outbox", "owner_report"):
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0], 3
                )
            self.assertEqual(
                Controller(self.catalog).current()["asof"], NOW + 8 * SECOND
            )


if __name__ == "__main__":
    bootstrap(Path(sys.argv[1]))
