"""Synthetic cross-language fixture using the actual exact matrix kernel."""

from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal, localcontext
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import CatalogIndex, Envelope
from fertile_finance.core.read_projection import histogram
from fertile_finance.core.research_plan import encode
from fertile_finance.domain.matrix_factor_correlation import (
    MatrixCorrelationConfig,
    compute_sharded_factor_correlation_matrix,
)
from fertile_finance.runtime.research.factor_views import (
    publish_correlations,
    publish_screener,
)
import test_matrix_factor_mining_and_corr as _fixture


def bundle_and_catalog():
    inputs, timestamps, _, universe, dataset = (
        _fixture.ShardedMatrixCorrelationTests()._build_factor_series_fixture(4)
    )
    config = MatrixCorrelationConfig(
        matrix_id="corr/demo",
        matrix_version=1,
        universe_ref=universe,
        dataset_snapshot_refs=(dataset,),
        window_start_ns=timestamps[0],
        window_end_ns=timestamps[-1],
        frequency="1d",
        target="factor_value",
        method="spearman",
        missing_pair_rule="pairwise_complete",
        min_valid_pairs=5,
        block_size=2,
        num_shards=1,
        requested_backend="decimal_exact",
    )
    bundle = compute_sharded_factor_correlation_matrix(
        inputs, timestamps_ns=timestamps, config=config
    )
    env = bundle.matrix.envelope
    catalog = CatalogIndex(
        [
            env,
            *[
                Envelope(
                    ref=dep,
                    source="demo",
                    created_at_ns=env.created_at_ns,
                    as_of_ns=env.as_of_ns,
                    license=env.license,
                    visibility_partition="dev",
                    quality_status="verified",
                    review_state="approved",
                )
                for dep in env.dependencies
            ],
        ]
    )
    return bundle, catalog


def publish(root):
    bundle, catalog = bundle_and_catalog()
    when = 1_770_000_000
    ref = bundle.matrix.factor_refs[0]
    rankings = [
        {
            "object_ref": ref.to_dict(),
            "rank": 1,
            "study_digest": "a" * 64,
            "title": "合成研究",
            "rank_ic": "-0.03",
            "icir": "0.003",
            "net_return": "0.0101",
            "turnover": "0.2",
            "start": "2024-01-02",
            "end": "2024-06-01",
            "bar_frequency": "1d",
            "asset_scope": ["stock"],
            "horizon_bars": 3,
        }
    ]
    scores: dict[str, str | None] = {
        f"F{i}": str(i) + ".00000000000000000000000000000001" for i in range(523)
    }
    scores["MISS"] = None
    (root / "object-catalog.v1.json").write_bytes(encode(catalog.to_manifest_dict()))
    with localcontext() as ctx:
        ctx.prec = 3
        publish_screener(
            root,
            as_of=datetime.fromtimestamp(when, UTC),
            catalog=catalog,
            checked_ns=when * 10**9,
            rankings=rankings,
            sections={ref: {"full": scores}},
        )
    return publish_correlations(root, bundle, catalog=catalog, checked_ns=when * 10**9)


class FactorVisualTests(unittest.TestCase):
    def test_complete_population_versus_bounded_detail_and_matrix_commitment(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            path = publish(root)
            entry = json.loads(
                (root / "finance-state/factor-research/screener-v1.json").read_bytes()
            )["items"][0]
            universe = entry["universes"][0]
            self.assertEqual(universe["rows"], [])
            self.assertEqual(sum(b["count"] for b in universe["histogram_bins"]), 523)
            self.assertEqual(len(json.loads(path.read_bytes())["observations"]), 5)
            self.assertEqual(publish(root).read_bytes(), path.read_bytes())

    def test_held_or_revoked_dependency_cannot_be_published(self):
        bundle, catalog = bundle_and_catalog()
        first = catalog.get(bundle.matrix.factor_refs[0])
        for change in (
            {"visibility_partition": "holdout"},
            {"review_state": "revoked"},
            {"license": replace(first.license, display_allowed=False)},
        ):
            bad = CatalogIndex(
                [
                    replace(e, **change) if e == first else e
                    for e in catalog.all_envelopes()
                ]
            )
            with TemporaryDirectory() as folder, self.assertRaises(ValueError):
                publish_correlations(
                    Path(folder),
                    bundle,
                    catalog=bad,
                    checked_ns=1_770_000_000_000_000_000,
                )

    def test_exact_integer_tick_histogram_has_no_context_rounding_or_float_inputs(self):
        with localcontext() as ctx:
            ctx.prec = 3
            bins = histogram(
                [
                    "-1.00000000000000000000000000000001",
                    "1.00000000000000000000000000000001",
                    Decimal("1"),
                ]
            )
        self.assertEqual(bins[0]["lower"], "-1.00000000000000000000000000000001")
        self.assertEqual(bins[-1]["upper"], "1.00000000000000000000000000000001")
        self.assertEqual(
            histogram(["1", "1"]), [{"lower": "1", "upper": "1", "count": 2}]
        )
        with self.assertRaises(ValueError):
            histogram([1.25])
