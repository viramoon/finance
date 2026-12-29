"""Aggregate projections from synthetic F8 outputs only."""

from dataclasses import replace
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.domain.factor_projection import original_summary
from fertile_finance.domain.factor_read import (
    FactorReadEvaluation,
    FactorReadPermission,
    publish_factor_read_snapshot,
)
from fertile_finance.research_catalog import FactorResearchCatalog
from test_factor_read import AS_OF
from test_factor_research_catalog import definition, report_for


class ProjectionTests(unittest.TestCase):
    def test_periods_are_real_dated_marks_and_compatible_with_an_older_publication(
        self,
    ):
        factor = definition()
        report = report_for(factor)
        with TemporaryDirectory() as folder:

            def publish(**kwargs):
                return publish_factor_read_snapshot(
                    Path(folder),
                    as_of=AS_OF,
                    permissions={
                        (factor.factor_id, factor.version): FactorReadPermission(
                            factor.license, True, True
                        )
                    },
                    factors=[FactorResearchCatalog().register(factor)],
                    evaluations=[FactorReadEvaluation("fit", report)],
                    **kwargs,
                )

            with localcontext() as context:
                context.prec = 4
                path = publish()
                raw = path.read_bytes()
            wire = json.loads(raw)
            item = wire["factors"][0]
            result = wire["evaluations"][0]
            self.assertEqual(item["object_ref"]["id"], factor.factor_id)
            self.assertEqual(result["object_ref"]["id"], factor.factor_id + "/fit")
            first, second, held = result["windows"]
            self.assertNotIn("rolling_ic_series", held)
            self.assertNotIn("quantile_equity_series", held)
            self.assertEqual(first["rolling_ic_series"][0]["date"], "2026-01-05")
            with localcontext(RESEARCH_CONTEXT):
                net = report.windows[1].quantiles[1].cumulative_net_return
                assert net is not None
                expected = Decimal(1) + net
                self.assertEqual(
                    second["quantile_equity_series"][-1],
                    {
                        "date": "2026-01-08",
                        "quantile": 2,
                        "equity": format(expected, "f"),
                    },
                )
            item.pop("object_ref")
            wire["evaluations"][0] = original_summary(result)
            path.write_text(json.dumps(wire))
            self.assertEqual(
                publish(
                    prior_digest=sha256(path.read_bytes()).hexdigest()
                ).read_bytes(),
                raw,
            )
            broken = report.windows[0]
            period, last = broken.periods
            broken = replace(
                broken,
                periods=(
                    replace(period, ic={1: Decimal("1.00000000000000000001")}),
                    last,
                ),
            )
            report = replace(report, windows=(broken, *report.windows[1:]))
            with self.assertRaises(ValueError):
                publish()
            self.assertEqual(path.read_bytes(), raw)
