"""Unit and negative tests for research object identity, PIT datasets, factor DAG, correlation matrix, and model contracts."""

from dataclasses import replace
from decimal import Decimal
import json
import struct
import unittest

from fertile_finance.core.object_ref import (
    LOGICAL_CATEGORIES,
    OBJECT_CATEGORY_BY_KIND,
    OBJECT_KINDS,
    CatalogIndex,
    Envelope,
    LicensePolicy,
    MutableVersionError,
    ObjectContractError,
    ObjectRef,
    VersionConflictError,
    format_sha256_digest,
)
from fertile_finance.core.research_dataset import (
    ColumnSpec,
    CorporateActionRevision,
    DatasetContractError,
    DatasetLicenseError,
    DatasetPartitionManifest,
    EquityBarRecord,
    HoldoutContaminationError,
    MacroEarningsRecord,
    OptionChainEntry,
    OptionOpenInterestRecord,
    OptionQuoteRecord,
    OptionTradeRecord,
    PartitionDescriptor,
    PitLookaheadError,
    PitUniverseMembershipEntry,
    PrecisionViolationError,
    QuarantinedRecordError,
    SurvivorshipBackfillError,
    build_equity_bars_schema,
    build_macro_earnings_schema,
    build_options_quotes_schema,
    is_pit_universe_member,
    lookup_pit_option_state,
    resolve_pit_macro_events,
    validate_dataset_export,
    validate_pit_equity_slice,
    validate_pit_macro_slice,
    validate_pit_option_slice,
)
from fertile_finance.domain.factor_corr_matrix import (
    CorrelationMatrixError,
    CorrelationReferenceTracker,
    CorrelationTileDescriptor,
    FactorCorrelationMatrix,
    IncrementalAppendError,
    encode_correlation_tile_payload,
    validate_incremental_factor_append,
)
from fertile_finance.domain.factor_dag import (
    AmbiguousAliasError,
    DagNode,
    DanglingReferenceError,
    FactorDagCycleError,
    FactorDagError,
    FactorDagLookaheadError,
    FactorDefinitionVersion,
    FactorInputBinding,
    FactorLicenseError,
    ParameterSpec,
    UniverseScope,
    UnsupportedOperatorError,
    validate_factor_dag_in_catalog,
)
from fertile_finance.domain.model_artifact import (
    EvaluationSummary,
    LabelLeakageError,
    LabelSpec,
    ModelArtifact,
    PreprocessingStep,
    TimeWindow,
    TrainingConfig,
    UnsafeModelFormatError,
    verify_safe_weights_bytes,
)


DAY_NS = 86_400_000_000_000
BASE_NS = 1_704_067_200_000_000_000  # 2024-01-01T00:00:00Z


def _digest(tag: str) -> str:
    return format_sha256_digest(tag.encode("utf-8"))


def _default_license(
    *,
    cross_device: bool = True,
    hosted_colab: bool = True,
    display_allowed: bool = True,
    derive_allowed: bool = True,
    expires_at_ns: int | None = BASE_NS + 365 * DAY_NS,
    revoked: bool = False,
) -> LicensePolicy:
    return LicensePolicy(
        license_id="synthetic-research-v1",
        cross_device=cross_device,
        hosted_colab=hosted_colab,
        display_allowed=display_allowed,
        derive_allowed=derive_allowed,
        expires_at_ns=expires_at_ns,
        revoked=revoked,
        revoked_reason="provider revoked" if revoked else None,
    )


def _make_envelope(
    ref: ObjectRef,
    *,
    as_of_ns: int = BASE_NS + 30 * DAY_NS,
    created_at_ns: int = BASE_NS + 31 * DAY_NS,
    license_policy: LicensePolicy | None = None,
    visibility_partition: str = "dev",
    quality_status: str = "verified",
    review_state: str = "approved",
    dependencies: tuple[ObjectRef, ...] = (),
    outputs: tuple[ObjectRef, ...] = (),
    instruments: tuple[str, ...] = (),
    topics: tuple[str, ...] = (),
    window_start_ns: int | None = None,
    window_end_ns: int | None = None,
    storage_relpath: str | None = None,
) -> Envelope:
    return Envelope(
        ref=ref,
        source="synthetic_source",
        created_at_ns=created_at_ns,
        as_of_ns=as_of_ns,
        license=license_policy or _default_license(),
        visibility_partition=visibility_partition,
        quality_status=quality_status,
        review_state=review_state,
        dependencies=dependencies,
        outputs=outputs,
        instruments=instruments,
        topics=topics,
        window_start_ns=window_start_ns,
        window_end_ns=window_end_ns,
        storage_relpath=storage_relpath,
    )


class ObjectRefAndCatalogIndexTests(unittest.TestCase):
    def test_all_fourteen_kinds_cover_seven_categories(self) -> None:
        self.assertEqual(len(OBJECT_KINDS), 14)
        self.assertEqual(set(OBJECT_CATEGORY_BY_KIND.values()), set(LOGICAL_CATEGORIES))
        for idx, kind in enumerate(OBJECT_KINDS, start=1):
            ref = ObjectRef(
                kind=kind,
                id=f"sample/{kind}",
                version=idx,
                digest=_digest(f"obj-{kind}"),
            )
            self.assertIn(ref.category, LOGICAL_CATEGORIES)
            self.assertEqual(ObjectRef.from_dict(ref.to_dict()), ref)

    def test_forbids_mutable_latest_and_invalid_digests(self) -> None:
        for bad_version in ("latest", "LATEST", "head", "current", "*", "v1-latest"):
            with self.assertRaises(MutableVersionError):
                ObjectRef(
                    kind="dataset_bars",
                    id="us/equities_1d",
                    version=bad_version,
                    digest=_digest("v"),
                )
        for invalid in (0, -3, True, "0.0.0", "01"):
            with self.assertRaises(ObjectContractError):
                ObjectRef(
                    kind="dataset_bars",
                    id="us/equities_1d",
                    version=invalid,  # type: ignore[arg-type]
                    digest=_digest("v"),
                )
        with self.assertRaises(ObjectContractError):
            ObjectRef(
                kind="dataset_bars",
                id="us/equities_1d",
                version="1.0.0",
                digest="0" * 64,  # missing sha256: prefix
            )
        with self.assertRaises(ObjectContractError):
            LicensePolicy(
                license_id="bad-colab",
                cross_device=False,
                hosted_colab=True,
                display_allowed=False,
                derive_allowed=True,
            )

    def test_version_conflict_and_directory_relocation_invariance(self) -> None:
        ref_a = ObjectRef("dataset_bars", "eq/daily", 1, _digest("payload-a"))
        env_a = _make_envelope(
            ref_a, storage_relpath="batch-2026-12-22/bars/part-0.parquet"
        )
        catalog = CatalogIndex([env_a])

        # Relocating to a new batch directory keeps logical identity & logical_digest invariant.
        relocated = env_a.relocate("batch-2026-12-25/bars/part-0.parquet")
        self.assertEqual(relocated.ref, env_a.ref)
        self.assertEqual(relocated.logical_digest, env_a.logical_digest)
        catalog.register(relocated)
        self.assertEqual(
            catalog.resolve("dataset_bars", "eq/daily", 1).storage_relpath,
            "batch-2026-12-25/bars/part-0.parquet",
        )

        # Same (kind, id, version) with different digest must raise VersionConflictError.
        ref_conflict = ObjectRef("dataset_bars", "eq/daily", "1", _digest("payload-b"))
        env_conflict = _make_envelope(ref_conflict)
        with self.assertRaises(VersionConflictError):
            catalog.register(env_conflict)

        # Resolving "latest" is forbidden.
        with self.assertRaises(MutableVersionError):
            catalog.resolve("dataset_bars", "eq/daily", "latest")

    def test_forward_dependencies_keep_dangling_digest_separate_from_registered_path(
        self,
    ):
        a, b, c, d, e = (
            ObjectRef("factor_panel", name, 1, _digest(name)) for name in "abcde"
        )
        stale = ObjectRef(d.kind, d.id, d.version, _digest("stale"))
        for deps in ((b, c), (c, b)):
            catalog = CatalogIndex.rebuild(
                [
                    _make_envelope(a, dependencies=deps),
                    _make_envelope(b, dependencies=(stale,)),
                    _make_envelope(c, dependencies=(d,)),
                    _make_envelope(d, dependencies=(e,)),
                    _make_envelope(e, dependencies=(a, c)),
                ]
            )
            self.assertEqual(
                catalog.forward_dependencies(a, transitive=True),
                tuple(sorted((b, c, stale, d, e), key=ObjectRef.sort_key)),
            )
            self.assertEqual(len(catalog.detect_dangling_refs()), 1)

    def test_deep_catalog_and_canonical_back_edges(self) -> None:
        refs = [
            ObjectRef("study_run", f"n{i:04}", 1, _digest(str(i))) for i in range(1500)
        ]
        # The last three form a cycle whose smallest slot is not its entry point.
        refs[-3], refs[-2] = refs[-2], refs[-3]
        prefix = [
            _make_envelope(current, dependencies=(following,))
            for current, following in zip(refs, refs[1:])
        ]
        stale = replace(refs[0], digest=_digest("missing"))
        tail = _make_envelope(refs[-1], dependencies=(stale,))
        catalog = CatalogIndex([tail, *reversed(prefix)])
        self.assertEqual(catalog.detect_cycles(), ())
        self.assertEqual(catalog.detect_dangling_refs(), ((refs[-1], stale),))

        tail = replace(tail, dependencies=(refs[-3], refs[0]))
        expected = (
            (refs[-2], refs[-1], refs[-3], refs[-2]),
            (*refs, refs[0]),
        )
        for order in ([*prefix, tail], [tail, *reversed(prefix)]):
            self.assertEqual(CatalogIndex(order).detect_cycles(), expected)

    def test_registered_consumers_across_outputs_and_dependencies(self) -> None:
        root, direct, emitted, both, join, other, delayed, stale_child = (
            ObjectRef("study_run", name, 1, _digest(name)) for name in "abcdefgh"
        )
        alias = replace(root, version="1")
        missing = replace(other, digest=_digest("old-output"))
        old_root = replace(root, digest=_digest("old-root"))
        producer = _make_envelope(
            root,
            outputs=(replace(emitted, version="1"), both, missing, delayed),
            review_state="revoked",
        )
        catalog = CatalogIndex(
            [
                _make_envelope(both, dependencies=(root,)),
                _make_envelope(direct, dependencies=(alias,)),
                producer,
                _make_envelope(emitted),
                _make_envelope(other),
                _make_envelope(stale_child, dependencies=(old_root,)),
                _make_envelope(
                    join, dependencies=(emitted, direct, both), outputs=(root,)
                ),
            ]
        )
        self.assertEqual(catalog.detect_cycles(), ())  # Only dependencies count.
        self.assertEqual(catalog.reverse_consumers(alias), (direct, emitted, both))
        self.assertEqual(
            catalog.reverse_consumers(root, transitive=True),
            (direct, emitted, both, join),
        )
        # Downstream results use the registered version. Upstream results retain
        # the first declared version in breadth-first order, including aliases.
        self.assertEqual(catalog.reverse_consumers(root)[1].version, 1)
        self.assertEqual(catalog.forward_dependencies(join), (emitted, direct, both))
        self.assertEqual(
            catalog.forward_dependencies(join, transitive=True)[0].version, "1"
        )
        self.assertEqual(
            catalog.detect_revoked_or_expired_licenses(include_transitive=False),
            (root,),
        )
        self.assertEqual(
            catalog.detect_revoked_or_expired_licenses(),
            (root, direct, emitted, both, join),
        )
        self.assertEqual(
            catalog.detect_dangling_refs(),
            ((root, missing), (root, delayed), (stale_child, old_root)),
        )

        catalog.register(producer.relocate("staged/producer"))
        catalog.register(_make_envelope(delayed))
        rebuilt = CatalogIndex.from_manifest_dict(catalog.to_manifest_dict())
        for index in (catalog, rebuilt):
            self.assertEqual(
                index.reverse_consumers(root), (direct, emitted, both, delayed)
            )
            self.assertEqual(
                index.detect_revoked_or_expired_licenses(),
                (root, direct, emitted, both, join, delayed),
            )

    def test_catalog_lineage_cycles_dangling_revocation_and_pagination(self) -> None:
        bars_ref = ObjectRef("dataset_bars", "us/bars_1d", "1.0.0", _digest("bars"))
        macro_ref = ObjectRef("dataset_macro", "us/macro", "1.0.0", _digest("macro"))
        factor_ref = ObjectRef(
            "factor_definition", "alpha/mom_20", "1.0.0", _digest("mom")
        )
        panel_ref = ObjectRef(
            "factor_panel", "alpha/mom_20_panel", "r1", _digest("panel")
        )
        study_ref = ObjectRef("study_run", "studies/run_01", 1, _digest("run01"))

        bars_env = _make_envelope(
            bars_ref,
            instruments=("AAPL", "MSFT"),
            topics=("equities",),
            window_start_ns=BASE_NS,
            window_end_ns=BASE_NS + 10 * DAY_NS,
        )
        revoked_macro_env = _make_envelope(
            macro_ref,
            license_policy=_default_license(revoked=True),
            topics=("macro", "rates"),
            window_start_ns=BASE_NS,
            window_end_ns=BASE_NS + 20 * DAY_NS,
        )
        factor_env = _make_envelope(
            factor_ref,
            dependencies=(bars_ref, macro_ref),
            instruments=("AAPL",),
            topics=("momentum",),
        )
        study_env = _make_envelope(
            study_ref,
            dependencies=(factor_ref,),
            outputs=(panel_ref,),
            topics=("momentum",),
        )
        panel_env = _make_envelope(
            panel_ref,
            dependencies=(factor_ref, bars_ref),
            topics=("momentum",),
        )

        catalog = CatalogIndex.rebuild(
            [study_env, panel_env, bars_env, factor_env, revoked_macro_env]
        )
        rebuilt = CatalogIndex.from_manifest_dict(catalog.to_manifest_dict())
        self.assertEqual(len(rebuilt), 5)
        self.assertEqual(rebuilt.detect_dangling_refs(), ())
        self.assertEqual(rebuilt.detect_cycles(), ())

        # Forward & reverse lineage.
        self.assertEqual(
            set(rebuilt.forward_dependencies(study_ref, transitive=True)),
            {factor_ref, bars_ref, macro_ref},
        )
        self.assertEqual(
            set(rebuilt.reverse_consumers(bars_ref, transitive=True)),
            {factor_ref, study_ref, panel_ref},
        )

        # Revoked macro license taints factor_ref, study_ref, and panel_ref transitively.
        tainted = set(
            rebuilt.detect_revoked_or_expired_licenses(
                at_ns=BASE_NS + 5 * DAY_NS, include_transitive=True
            )
        )
        self.assertEqual(tainted, {macro_ref, factor_ref, study_ref, panel_ref})

        # Filtered pagination by topic, instrument, kind, and window.
        p1 = rebuilt.query(topic="momentum", limit=2)
        self.assertEqual(p1.total, 3)
        self.assertEqual(len(p1.items), 2)
        self.assertIsNotNone(p1.next_cursor)
        p2 = rebuilt.query(topic="momentum", limit=2, cursor=p1.next_cursor)
        self.assertEqual(len(p2.items), 1)
        self.assertIsNone(p2.next_cursor)

        inst_page = rebuilt.query(instrument="MSFT")
        self.assertEqual([e.ref for e in inst_page.items], [bars_ref])

        # Dangling ref and cycle detection.
        missing_ref = ObjectRef("library_card", "cards/c99", 1, _digest("c99"))
        cyc_a = ObjectRef("factor_definition", "cyc/a", 1, _digest("ca"))
        cyc_b = ObjectRef("factor_definition", "cyc/b", 1, _digest("cb"))
        bad_catalog = rebuilt.merge_incremental(
            [
                _make_envelope(cyc_a, dependencies=(cyc_b, missing_ref)),
                _make_envelope(cyc_b, dependencies=(cyc_a,)),
            ]
        )
        self.assertEqual(bad_catalog.detect_dangling_refs(), ((cyc_a, missing_ref),))
        cycles = bad_catalog.detect_cycles()
        self.assertEqual(len(cycles), 1)
        self.assertEqual(set(cycles[0]), {cyc_a, cyc_b})


class ResearchDatasetPitContractsTests(unittest.TestCase):
    def test_exact_decimal_schemas_reject_floats_and_zero_fill(self) -> None:
        with self.assertRaises(PrecisionViolationError):
            ColumnSpec("raw_close", "float64", semantic_role="price")
        with self.assertRaises(PrecisionViolationError):
            ColumnSpec("raw_vol", "string", semantic_role="volume")
        with self.assertRaises(PrecisionViolationError):
            EquityBarRecord(
                instrument_id="eq.us.aapl",
                listing_root="AAPL",
                frequency="1d",
                timezone="America/New_York",
                calendar="XNYS",
                adjustment_basis="raw_unadjusted",
                corporate_action_revision="rev-0",
                exchange_ts_ns=BASE_NS,
                first_available_ts_ns=BASE_NS + 1_000,
                recorded_ts_ns=BASE_NS + 2_000,
                gap_status="bar",
                open_px=185.25,  # type: ignore[arg-type]
                high_px="186.00",
                low_px="184.50",
                close_px="185.75",
                volume_qty="1000",
                amount_notional="185500.00",
            )

        # explicit_zero_volume allows volume_qty=0 with null prices, rejecting fake 0 prices.
        zero_vol_bar = EquityBarRecord(
            instrument_id="eq.us.thin",
            listing_root="THIN",
            frequency="1m",
            timezone="America/New_York",
            calendar="XNYS",
            adjustment_basis="raw_unadjusted",
            corporate_action_revision="rev-0",
            exchange_ts_ns=BASE_NS,
            first_available_ts_ns=BASE_NS + 1_000,
            recorded_ts_ns=BASE_NS + 2_000,
            gap_status="explicit_zero_volume",
            volume_qty=Decimal("0"),
        )
        self.assertIsNone(zero_vol_bar.close_px)
        self.assertEqual(zero_vol_bar.volume_qty, Decimal("0"))

        with self.assertRaises(DatasetContractError):
            EquityBarRecord(
                instrument_id="eq.us.thin",
                listing_root="THIN",
                frequency="1m",
                timezone="America/New_York",
                calendar="XNYS",
                adjustment_basis="raw_unadjusted",
                corporate_action_revision="rev-0",
                exchange_ts_ns=BASE_NS,
                first_available_ts_ns=BASE_NS + 1_000,
                recorded_ts_ns=BASE_NS + 2_000,
                gap_status="settled_sparse",
                volume_qty=Decimal("0"),
            )

    def test_equity_pit_universe_membership_blocks_survivorship_backfill(self) -> None:
        memberships = (
            PitUniverseMembershipEntry(
                instrument_id="eq.us.aapl",
                listing_root="AAPL",
                effective_ts_ns=BASE_NS,
                first_available_ts_ns=BASE_NS,
                recorded_ts_ns=BASE_NS,
                is_member=True,
            ),
            # IPO / index entrant effective only on Day 10.
            PitUniverseMembershipEntry(
                instrument_id="eq.us.newco",
                listing_root="NEWC",
                effective_ts_ns=BASE_NS + 10 * DAY_NS,
                first_available_ts_ns=BASE_NS + 10 * DAY_NS,
                recorded_ts_ns=BASE_NS + 10 * DAY_NS,
                is_member=True,
            ),
        )
        valid_bar = EquityBarRecord(
            instrument_id="eq.us.aapl",
            listing_root="AAPL",
            frequency="1d",
            timezone="America/New_York",
            calendar="XNYS",
            adjustment_basis="point_in_time_split",
            corporate_action_revision="split-v1",
            exchange_ts_ns=BASE_NS + 2 * DAY_NS,
            first_available_ts_ns=BASE_NS + 2 * DAY_NS + 1_000,
            recorded_ts_ns=BASE_NS + 2 * DAY_NS + 2_000,
            gap_status="bar",
            open_px="100.00",
            high_px="102.00",
            low_px="99.50",
            close_px="101.25",
            volume_qty="50000",
            amount_notional="5050000.00",
        )
        split_rev_visible = CorporateActionRevision(
            revision_id="split-v1",
            instrument_id="eq.us.aapl",
            action_kind="split",
            effective_date="2024-01-02",
            factor_numerator=Decimal("1"),
            factor_denominator=Decimal("1"),
            first_available_ts_ns=BASE_NS + DAY_NS,
            recorded_ts_ns=BASE_NS + DAY_NS,
        )
        checked = validate_pit_equity_slice(
            [valid_bar],
            cutoff_ns=BASE_NS + 5 * DAY_NS,
            memberships=memberships,
            revisions=(split_rev_visible,),
        )
        self.assertEqual(checked, (valid_bar,))

        for clock in ("public", "recorded"):

            def verify(bars, revs=(), members=memberships):
                return validate_pit_equity_slice(
                    bars,
                    cutoff_ns=BASE_NS + 5 * DAY_NS,
                    memberships=members,
                    revisions=revs,
                    clock=clock,
                )

            raw = replace(valid_bar, adjustment_basis="raw_unadjusted")
            self.assertEqual(verify([raw, raw]), (raw,))
            with self.assertRaises(SurvivorshipBackfillError):
                verify([valid_bar])
            for order in (False, True):

                def ordered(pair):
                    return pair[::-1] if order else pair

                with self.assertRaises(DatasetContractError):
                    verify(ordered([raw, replace(raw, close_px="101.50")]))
                with self.assertRaises(SurvivorshipBackfillError):
                    verify(
                        [valid_bar],
                        ordered(
                            [
                                split_rev_visible,
                                replace(
                                    split_rev_visible, factor_denominator=Decimal(3)
                                ),
                            ]
                        ),
                    )
                with self.assertRaises(SurvivorshipBackfillError):
                    verify(
                        [raw],
                        members=ordered(
                            [memberships[0], replace(memberships[0], is_member=False)]
                        ),
                    )

        # Backfilling NEWC into Day 2 (before Day 10 membership) must fail even at cutoff Day 15!
        backfilled_bar = replace(
            valid_bar,
            instrument_id="eq.us.newco",
            listing_root="NEWC",
            adjustment_basis="raw_unadjusted",
        )
        with self.assertRaises(SurvivorshipBackfillError):
            validate_pit_equity_slice(
                [backfilled_bar],
                cutoff_ns=BASE_NS + 15 * DAY_NS,
                memberships=memberships,
            )

        # Future corporate action split published at Day 20 leaking into cutoff Day 5 must fail!
        future_split = replace(
            split_rev_visible, first_available_ts_ns=BASE_NS + 20 * DAY_NS
        )
        with self.assertRaises(SurvivorshipBackfillError):
            validate_pit_equity_slice(
                [valid_bar],
                cutoff_ns=BASE_NS + 5 * DAY_NS,
                memberships=memberships,
                revisions=(future_split,),
            )

    def test_equity_membership_matches_the_root_at_each_effective_time(self) -> None:
        before = EquityBarRecord(
            instrument_id="eq.test",
            listing_root="OLD",
            frequency="1m",
            timezone="UTC",
            calendar="XNYS",
            adjustment_basis="raw_unadjusted",
            corporate_action_revision="raw",
            exchange_ts_ns=9,
            first_available_ts_ns=9,
            recorded_ts_ns=9,
            gap_status="missing",
        )
        after = replace(
            before,
            listing_root="NEW",
            exchange_ts_ns=10,
            first_available_ts_ns=10,
            recorded_ts_ns=10,
        )
        original = PitUniverseMembershipEntry("eq.test", "OLD", 1, 1, 1, True)
        renamed = PitUniverseMembershipEntry("eq.test", "NEW", 10, 11, 15, True)
        removed = PitUniverseMembershipEntry("eq.test", "NEW", 20, 19, 19, False)
        members = (removed, renamed, original, renamed)

        def verify(bars, clock="public", cutoff=20):
            return validate_pit_equity_slice(
                bars, memberships=members, clock=clock, cutoff_ns=cutoff
            )

        self.assertEqual(verify([after, before]), (before, after))
        self.assertEqual(verify([after], cutoff=11), (after,))
        self.assertEqual(verify([after], "recorded", 15), (after,))
        with self.assertRaises(SurvivorshipBackfillError):
            verify([after], "recorded", 14)
        with self.assertRaises(SurvivorshipBackfillError):
            verify([replace(before, listing_root="NEW")])
        with self.assertRaises(SurvivorshipBackfillError):
            verify([replace(after, listing_root="OLD")])
        with self.assertRaises(SurvivorshipBackfillError):
            verify(
                [
                    replace(
                        after,
                        exchange_ts_ns=20,
                        first_available_ts_ns=20,
                        recorded_ts_ns=20,
                    )
                ]
            )

    def test_equity_slice_indexes_members_once_and_checks_only_winning_ties(
        self,
    ) -> None:
        class Memberships(list[PitUniverseMembershipEntry]):
            scans = 0

            def __iter__(self):
                self.scans += 1
                return super().__iter__()

        active = PitUniverseMembershipEntry("eq.test", "ONE", 1, 1, 1, True)
        conflict = replace(active, is_member=False)
        correction = replace(active, first_available_ts_ns=2, recorded_ts_ns=4)
        members = Memberships([conflict, correction, active])
        bars = tuple(
            EquityBarRecord(
                "eq.test",
                "ONE",
                "1m",
                "UTC",
                "XNYS",
                "raw_unadjusted",
                "raw",
                t,
                t,
                t,
                "missing",
            )
            for t in (1, 2, 3)
        )
        self.assertEqual(
            validate_pit_equity_slice(reversed(bars), memberships=members, cutoff_ns=3),
            bars,
        )
        self.assertEqual(members.scans, 1)
        with self.assertRaisesRegex(SurvivorshipBackfillError, "Conflicting"):
            validate_pit_equity_slice(
                bars, memberships=members, cutoff_ns=3, clock="recorded"
            )
        for rows in (members, members[::-1]):
            self.assertTrue(
                is_pit_universe_member(
                    "eq.test", bar_ts_ns=1, cutoff_ns=3, memberships=rows
                )
            )
            with self.assertRaisesRegex(SurvivorshipBackfillError, "Conflicting"):
                is_pit_universe_member(
                    "eq.test",
                    bar_ts_ns=1,
                    cutoff_ns=3,
                    memberships=rows,
                    clock="recorded",
                )

    def test_options_pit_lookup_prevents_t_plus_1_oi_leak_and_stale_quotes(
        self,
    ) -> None:
        # Day T = 2024-01-02; intraday decision at 15:00 UTC.
        day_t_open = BASE_NS + DAY_NS + 14 * 3_600_000_000_000
        intraday_cutoff = BASE_NS + DAY_NS + 15 * 3_600_000_000_000
        t_plus_1_morning = BASE_NS + 2 * DAY_NS + 11 * 3_600_000_000_000

        c_fresh = OptionChainEntry(
            contract_id="opt.spy.20240119.c.480",
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("480.00"),
            right="C",
            multiplier=Decimal("100"),
            exchange_ts_ns=BASE_NS,
            first_available_ts_ns=BASE_NS,
            recorded_ts_ns=BASE_NS,
        )
        c_stale = OptionChainEntry(
            contract_id="opt.spy.20240119.p.420",
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("420.00"),
            right="P",
            multiplier=Decimal("100"),
            exchange_ts_ns=BASE_NS,
            first_available_ts_ns=BASE_NS,
            recorded_ts_ns=BASE_NS,
        )

        q_fresh = OptionQuoteRecord(
            contract_id=c_fresh.contract_id,
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("480.00"),
            right="C",
            multiplier=Decimal("100"),
            bid_px=Decimal("5.10"),
            ask_px=Decimal("5.20"),
            bid_size=Decimal("25"),
            ask_size=Decimal("30"),
            exchange_ts_ns=intraday_cutoff - 2_000_000_000,
            quote_ts_ns=intraday_cutoff - 2_000_000_000,
            first_available_ts_ns=intraday_cutoff - 2_000_000_000,
            recorded_ts_ns=intraday_cutoff - 1_000_000_000,
        )
        q_stale = OptionQuoteRecord(
            contract_id=c_stale.contract_id,
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("420.00"),
            right="P",
            multiplier=Decimal("100"),
            bid_px=Decimal("0.45"),
            ask_px=Decimal("0.55"),
            bid_size=Decimal("10"),
            ask_size=Decimal("10"),
            exchange_ts_ns=day_t_open,
            quote_ts_ns=day_t_open,  # 1 hour old -> exceeds 60s max_staleness_ns
            first_available_ts_ns=day_t_open,
            recorded_ts_ns=day_t_open,
        )
        trade = OptionTradeRecord(
            contract_id=c_fresh.contract_id,
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("480.00"),
            right="C",
            multiplier=Decimal("100"),
            price=Decimal("5.15"),
            size=Decimal("10"),
            exchange_ts_ns=intraday_cutoff - 1_500_000_000,
            quote_ts_ns=intraday_cutoff - 2_000_000_000,
            first_available_ts_ns=intraday_cutoff - 1_500_000_000,
            recorded_ts_ns=intraday_cutoff - 1_000_000_000,
        )

        # Prior day T-1 OI already published at Day T morning (09:00 UTC).
        oi_prev = OptionOpenInterestRecord(
            contract_id=c_fresh.contract_id,
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("480.00"),
            right="C",
            multiplier=Decimal("100"),
            as_of_session_date="2024-01-01",
            open_interest=Decimal("12500"),
            exchange_ts_ns=BASE_NS + 21 * 3_600_000_000_000,
            quote_ts_ns=None,
            first_available_ts_ns=BASE_NS + DAY_NS + 11 * 3_600_000_000_000,
            recorded_ts_ns=BASE_NS + DAY_NS + 11 * 3_600_000_000_000,
        )
        # Day T EOD OI published next morning at T+1 11:00 UTC (MUST NOT leak at intraday_cutoff!).
        oi_t_eod_published_t_plus_1 = OptionOpenInterestRecord(
            contract_id=c_fresh.contract_id,
            listing_root="SPY",
            underlying_id="eq.us.spy",
            expiry_date="2024-01-19",
            strike=Decimal("480.00"),
            right="C",
            multiplier=Decimal("100"),
            as_of_session_date="2024-01-02",
            open_interest=Decimal("19800"),
            exchange_ts_ns=BASE_NS + DAY_NS + 21 * 3_600_000_000_000,
            quote_ts_ns=None,
            first_available_ts_ns=t_plus_1_morning,
            recorded_ts_ns=t_plus_1_morning,
        )

        spy_bar = EquityBarRecord(
            instrument_id="eq.us.spy",
            listing_root="SPY",
            frequency="1m",
            timezone="America/New_York",
            calendar="XNYS",
            adjustment_basis="raw_unadjusted",
            corporate_action_revision="rev-0",
            exchange_ts_ns=intraday_cutoff - 60_000_000_000,
            first_available_ts_ns=intraday_cutoff - 59_000_000_000,
            recorded_ts_ns=intraday_cutoff - 58_000_000_000,
            gap_status="bar",
            open_px="476.10",
            high_px="476.50",
            low_px="476.00",
            close_px="476.40",
            volume_qty="15000",
            amount_notional="7146000.00",
        )
        cpi_event = MacroEarningsRecord(
            event_id="ev.us.cpi.202312",
            category="macro",
            series_id="us_cpi_yoy",
            period="2023-12",
            instrument_id=None,
            revision_seq=1,
            value=Decimal("3.4"),
            unit="pct",
            release_ts_ns=day_t_open - 3_600_000_000_000,
            first_available_ts_ns=day_t_open - 3_600_000_000_000,
            recorded_ts_ns=day_t_open - 3_500_000_000_000,
        )

        snap = lookup_pit_option_state(
            underlying_id="eq.us.spy",
            cutoff_ns=intraday_cutoff,
            max_staleness_ns=60_000_000_000,  # 60s
            chain_entries=(c_fresh, c_stale),
            trades=(trade,),
            quotes=(q_fresh, q_stale),
            open_interests=(oi_prev, oi_t_eod_published_t_plus_1),
            underlying_bars=(spy_bar,),
            macro_events=(cpi_event,),
        )
        self.assertEqual(len(snap.chain), 2)
        self.assertEqual(list(snap.quotes.keys()), [c_fresh.contract_id])
        self.assertEqual(snap.stale_quote_contracts, (c_stale.contract_id,))
        self.assertEqual(
            snap.open_interest[c_fresh.contract_id].open_interest,
            Decimal("12500"),
        )
        self.assertEqual(snap.underlying_bar, spy_bar)
        self.assertEqual(snap.macro_events, (cpi_event,))

        for clock in ("public", "recorded"):

            def lookup(**kw):
                return lookup_pit_option_state(
                    chain_entries=kw.pop("chain_entries", (c_fresh,)),
                    underlying_id=c_fresh.underlying_id,
                    cutoff_ns=intraday_cutoff,
                    max_staleness_ns=60_000_000_000,
                    clock=clock,
                    **kw,
                )

            for field, item in (
                ("trades", trade),
                ("open_interests", oi_prev),
                ("quotes", q_fresh),
            ):
                for k, v in dict(
                    underlying_id="eq.us.other",
                    listing_root="OTHER",
                    expiry_date="2024-01-20",
                    strike=Decimal(400),
                    multiplier=Decimal(10),
                    right="P",
                ).items():
                    with self.assertRaises(DatasetContractError):
                        lookup(**{field: (replace(item, **{k: v}),)})
            with self.assertRaises(PitLookaheadError):
                lookup(
                    underlying_bars=[
                        replace(spy_bar, adjustment_basis="split_adjusted")
                    ]
                )
            revised = replace(
                spy_bar,
                corporate_action_revision="rev-1",
                first_available_ts_ns=spy_bar.first_available_ts_ns + 10,
                recorded_ts_ns=spy_bar.recorded_ts_ns + 10,
            )
            for bars in ((spy_bar, revised), (revised, spy_bar)):
                self.assertEqual(lookup(underlying_bars=bars).underlying_bar, revised)
            for bad in (
                replace(oi_prev, as_of_session_date="2024-01-05"),
                replace(oi_prev, quote_ts_ns=intraday_cutoff + 1),
            ):
                self.assertFalse(lookup(open_interests=[bad]).open_interest)
                with self.assertRaises(PitLookaheadError):
                    validate_pit_option_slice(
                        open_interests=[bad],
                        cutoff_ns=intraday_cutoff,
                        max_staleness_ns=60_000_000_000,
                        clock=clock,
                    )
            with self.assertRaises(DatasetContractError):
                lookup(chain_entries=[c_fresh, replace(c_fresh, is_listed=False)])
            with self.assertRaises(DatasetContractError):
                lookup(
                    open_interests=[oi_prev, replace(oi_prev, open_interest=Decimal(2))]
                )

        # Submitting T+1 published OI into Day T intraday validator raises PitLookaheadError.
        with self.assertRaises(PitLookaheadError):
            validate_pit_option_slice(
                cutoff_ns=intraday_cutoff,
                max_staleness_ns=60_000_000_000,
                quotes=(q_fresh,),
                open_interests=(oi_t_eod_published_t_plus_1,),
            )

        # At T+1 morning after publication, OI becomes legitimately visible.
        snap_next_day = lookup_pit_option_state(
            underlying_id="eq.us.spy",
            cutoff_ns=t_plus_1_morning,
            max_staleness_ns=86_400_000_000_000,
            chain_entries=(c_fresh,),
            open_interests=(oi_prev, oi_t_eod_published_t_plus_1),
        )
        self.assertEqual(
            snap_next_day.open_interest[c_fresh.contract_id].open_interest,
            Decimal("19800"),
        )

    def test_macro_dual_clock_revisions_and_quarantine_exclusion(self) -> None:
        rev1 = MacroEarningsRecord(
            event_id="ev.gdp.q3.r1",
            category="macro",
            series_id="us_gdp_qoq",
            period="2023Q3",
            instrument_id=None,
            revision_seq=1,
            value=Decimal("4.9"),
            unit="pct",
            release_ts_ns=BASE_NS + DAY_NS,
            first_available_ts_ns=BASE_NS + DAY_NS,
            recorded_ts_ns=BASE_NS + DAY_NS + 100,
        )
        # Revision 2 published publicly on Day 5, but recorded into local archive on Day 8.
        rev2 = MacroEarningsRecord(
            event_id="ev.gdp.q3.r2",
            category="macro",
            series_id="us_gdp_qoq",
            period="2023Q3",
            instrument_id=None,
            revision_seq=2,
            value=Decimal("5.2"),
            unit="pct",
            release_ts_ns=BASE_NS + 5 * DAY_NS,
            first_available_ts_ns=BASE_NS + 5 * DAY_NS,
            recorded_ts_ns=BASE_NS + 8 * DAY_NS,
        )
        quarantined_eps = MacroEarningsRecord(
            event_id="ev.aapl.bad_filing",
            category="earnings",
            series_id="eps_diluted",
            period="2025Q4",
            instrument_id="eq.us.aapl",
            revision_seq=1,
            value=Decimal("2.18"),
            unit="USD/sh",
            release_ts_ns=BASE_NS + DAY_NS,
            first_available_ts_ns=BASE_NS + DAY_NS,
            recorded_ts_ns=BASE_NS + DAY_NS,
            quarantined=True,
            quarantine_reason="future fiscal period",
        )

        # At Day 6: public clock sees rev2 (5.2), recorded clock still sees rev1 (4.9),
        # and quarantined row is unconditionally excluded from both!
        pub = resolve_pit_macro_events(
            (rev1, rev2, quarantined_eps),
            cutoff_ns=BASE_NS + 6 * DAY_NS,
            clock="public",
        )
        rec = resolve_pit_macro_events(
            (rev1, rev2, quarantined_eps),
            cutoff_ns=BASE_NS + 6 * DAY_NS,
            clock="recorded",
        )
        self.assertEqual([r.value for r in pub], [Decimal("5.2")])
        self.assertEqual([r.value for r in rec], [Decimal("4.9")])

        with self.assertRaises(QuarantinedRecordError):
            validate_pit_macro_slice(
                (quarantined_eps,), cutoff_ns=BASE_NS + 10 * DAY_NS
            )

    def test_partition_manifest_forbids_holdout_mixing_and_unlicensed_colab_export(
        self,
    ) -> None:
        bars_schema = build_equity_bars_schema("1d")
        self.assertEqual(build_options_quotes_schema().dataset_kind, "dataset_options")
        self.assertEqual(build_macro_earnings_schema().dataset_kind, "dataset_macro")

        dev_ref = ObjectRef("dataset_bars", "us/bars_1d_dev", 1, _digest("bars-dev"))
        local_only_env = _make_envelope(
            dev_ref,
            as_of_ns=BASE_NS + 20 * DAY_NS,
            license_policy=_default_license(cross_device=True, hosted_colab=False),
            visibility_partition="dev",
        )
        dev_part = PartitionDescriptor(
            partition_id="p-2024-01-w1",
            format="parquet",
            relpath="bars/dev/2024-01-w1.parquet",
            visibility_partition="dev",
            row_count=2500,
            columns=bars_schema.column_names,
            start_ts_ns=BASE_NS,
            end_ts_ns=BASE_NS + 5 * DAY_NS,
            max_first_available_ts_ns=BASE_NS + 5 * DAY_NS,
            sha256=_digest("part-1"),
            size_bytes=65536,
        )
        holdout_part = replace(
            dev_part,
            partition_id="p-2024-01-holdout",
            relpath="bars/holdout/2024-01-w3.parquet",
            visibility_partition="holdout",
        )

        # Mixing a holdout partition into a dev manifest is strictly forbidden.
        with self.assertRaises(HoldoutContaminationError):
            DatasetPartitionManifest(
                envelope=local_only_env,
                dataset_schema=bars_schema,
                partitions=(dev_part, holdout_part),
            )

        # Crossing holdout_boundary_ns inside a dev manifest is also forbidden.
        with self.assertRaises(HoldoutContaminationError):
            DatasetPartitionManifest(
                envelope=local_only_env,
                dataset_schema=bars_schema,
                partitions=(dev_part,),
                holdout_boundary_ns=BASE_NS + 4 * DAY_NS,
            )

        manifest = DatasetPartitionManifest(
            envelope=local_only_env,
            dataset_schema=bars_schema,
            partitions=(dev_part,),
            holdout_boundary_ns=BASE_NS + 10 * DAY_NS,
        )
        self.assertEqual(
            DatasetPartitionManifest.decode_canonical(manifest.encode_canonical()),
            manifest,
        )

        # Local & cross-device 24h node allowed, but hosted Colab rejected when hosted_colab=False!
        validate_dataset_export(
            manifest, target="research_node_cross_device", at_ns=BASE_NS + 25 * DAY_NS
        )
        with self.assertRaises(DatasetLicenseError):
            validate_dataset_export(
                manifest, target="hosted_colab", at_ns=BASE_NS + 25 * DAY_NS
            )


class FactorDagContractsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.bars_ref = ObjectRef(
            "dataset_bars", "us/bars_1d", "1.0.0", _digest("bars-1d")
        )
        self.bars_env = _make_envelope(self.bars_ref)

    def _make_factor_def(
        self,
        *,
        nodes: tuple[DagNode, ...],
        output_node: str = "out",
        param_specs: tuple[ParameterSpec, ...] = (),
        declared_warmup_bars: int | None = None,
        inputs: tuple[FactorInputBinding, ...] | None = None,
        license_policy: LicensePolicy | None = None,
        ref_id: str = "alpha/rev_mom",
    ) -> FactorDefinitionVersion:
        inps = inputs or (
            FactorInputBinding(
                alias="close_px",
                source_kind="dataset_column",
                ref=self.bars_ref,
                column="close_px",
            ),
            FactorInputBinding(
                alias="sector_code",
                source_kind="dataset_column",
                ref=self.bars_ref,
                column="sector_exposure",
            ),
        )
        deps = tuple({inp.ref for inp in inps})
        f_ref = ObjectRef("factor_definition", ref_id, "1.0.0", _digest(ref_id))
        f_env = _make_envelope(
            f_ref,
            dependencies=deps,
            license_policy=license_policy or _default_license(),
        )
        return FactorDefinitionVersion(
            envelope=f_env,
            inputs=inps,
            nodes=nodes,
            output_node=output_node,
            unit="zscore",
            frequency="1d",
            universe_scope=UniverseScope(
                universe_id="us_liquid_500",
                asset_classes=("equity", "etf"),
                calendar="XNYS",
                min_listing_age_bars=20,
            ),
            param_specs=param_specs,
            declared_warmup_bars=declared_warmup_bars,
        )

    def test_three_tier_separation_warmup_derivation_and_decimal_execution(
        self,
    ) -> None:
        definition = self._make_factor_def(
            param_specs=(
                ParameterSpec("ret_lag", "int", default=2, min_value=1, max_value=60),
                ParameterSpec(
                    "smooth_win", "int", default=3, min_value=2, max_value=60
                ),
            ),
            nodes=(
                DagNode("ret", "pct_change", ("close_px",), {"periods": "$ret_lag"}),
                DagNode("smooth", "rolling_mean", ("ret",), {"window": "$smooth_win"}),
                DagNode("ranked", "cs_rank", ("smooth",)),
                DagNode(
                    "neut",
                    "neutralize",
                    ("ranked", "sector_code"),
                    {"add_intercept": True},
                ),
                DagNode(
                    "out",
                    "clip",
                    ("neut",),
                    {"low": Decimal("-3"), "high": Decimal("3")},
                ),
            ),
        )
        self.assertEqual(
            FactorDefinitionVersion.decode_canonical(definition.encode_canonical()),
            definition,
        )
        self.assertEqual(definition.dataset_refs, (self.bars_ref,))

        # Tier 2: Two distinct Parameter Instances from the same Tier-1 Definition Version.
        inst_short = definition.instantiate({"ret_lag": 1, "smooth_win": 2})
        inst_long = definition.instantiate({"ret_lag": 3, "smooth_win": 4})
        self.assertEqual(inst_short.definition_ref, inst_long.definition_ref)
        self.assertNotEqual(inst_short.instance_digest, inst_long.instance_digest)
        self.assertEqual(inst_short.warmup_bars, 1 + (2 - 1))  # 2
        self.assertEqual(inst_long.warmup_bars, 3 + (4 - 1))  # 6

        # Execute inst_short in pure Decimal stdlib over 4 assets x 5 bars.
        timestamps = [BASE_NS + i * DAY_NS for i in range(5)]
        panel_out = inst_short.evaluate_panel(
            {
                "close_px": {
                    "A": [
                        Decimal("100"),
                        Decimal("102"),
                        Decimal("105"),
                        Decimal("110"),
                        Decimal("112"),
                    ],
                    "B": [
                        Decimal("100"),
                        Decimal("99"),
                        Decimal("98"),
                        Decimal("97"),
                        Decimal("96"),
                    ],
                    "C": [
                        Decimal("50"),
                        Decimal("51"),
                        Decimal("50"),
                        Decimal("53"),
                        Decimal("55"),
                    ],
                    "D": [
                        Decimal("80"),
                        Decimal("80"),
                        Decimal("82"),
                        Decimal("81"),
                        Decimal("84"),
                    ],
                },
                "sector_code": {
                    "A": [
                        Decimal("0"),
                        Decimal("0"),
                        Decimal("0"),
                        Decimal("0"),
                        Decimal("0"),
                    ],
                    "B": [
                        Decimal("1"),
                        Decimal("1"),
                        Decimal("1"),
                        Decimal("1"),
                        Decimal("1"),
                    ],
                    "C": [
                        Decimal("0"),
                        Decimal("0"),
                        Decimal("0"),
                        Decimal("0"),
                        Decimal("0"),
                    ],
                    "D": [
                        Decimal("1"),
                        Decimal("1"),
                        Decimal("1"),
                        Decimal("1"),
                        Decimal("1"),
                    ],
                },
            },
            timestamps_ns=timestamps,
        )
        for aid in ("A", "B", "C", "D"):
            # Warmup bars [0, 1] are masked to None; post-warmup bars [2, 3, 4] are exact Decimals.
            self.assertIsNone(panel_out[aid][0])
            self.assertIsNone(panel_out[aid][1])
            self.assertIsInstance(panel_out[aid][4], Decimal)

        # Tier 3: Frozen PIT Observation Snapshot bound to inst_short.
        snap_ref = ObjectRef("factor_panel", "alpha/rev_mom_snap", 1, _digest("snap1"))
        snap_env = _make_envelope(
            snap_ref, dependencies=(definition.envelope.ref, self.bars_ref)
        )
        snapshot = inst_short.create_observation_snapshot(
            envelope=snap_env,
            dataset_snapshot_refs=(self.bars_ref,),
            window_start_ns=timestamps[0],
            window_end_ns=timestamps[-1],
            decision_cutoff_ns=timestamps[-1] + 1_000,
            observation_count=12,
            asset_count=4,
            partition_manifest_digest=_digest("panel-manifest"),
        )
        self.assertEqual(snapshot.parameter_instance_digest, inst_short.instance_digest)

    def test_additional_operators_ts_and_conditioning(self) -> None:
        inps = (
            FactorInputBinding("px", "dataset_column", self.bars_ref, "close_px"),
            FactorInputBinding(
                "amt", "dataset_column", self.bars_ref, "amount_notional"
            ),
            FactorInputBinding("vol", "dataset_column", self.bars_ref, "volume_qty"),
        )
        fdef = self._make_factor_def(
            inputs=inps,
            ref_id="alpha/full_ops",
            nodes=(
                DagNode("lag1", "lag", ("px",), {"periods": 1}),
                DagNode("d1", "delta", ("px",), {"periods": 1}),
                DagNode("rstd", "rolling_std", ("d1",), {"window": 2}),
                DagNode("rsum", "rolling_sum", ("vol",), {"window": 2}),
                DagNode("ema2", "ema", ("px",), {"span": 2}),
                DagNode("trank", "ts_rank", ("px",), {"window": 3}),
                DagNode("vwap_r", "vwap_ratio", ("px", "amt", "vol"), {"window": 2}),
                DagNode("dlin", "decay_linear", ("px",), {"window": 2}),
                DagNode(
                    "win",
                    "winsorize",
                    ("vwap_r",),
                    {"lower_q": Decimal("0.1"), "upper_q": Decimal("0.9")},
                ),
                DagNode("z", "cs_zscore", ("win",)),
                DagNode("ab", "abs", ("d1",)),
                DagNode("lp", "log1p", ("ab",)),
                DagNode("sg", "sign", ("d1",)),
                DagNode("sum1", "add", ("trank", "z")),
                DagNode("sub1", "sub", ("ema2", "lag1")),
                DagNode("mul1", "mul", ("lp", "sg")),
                DagNode("div1", "safe_div", ("sub1", "rstd"), {"eps": Decimal("1e-9")}),
                DagNode(
                    "out",
                    "where_regime",
                    ("rsum", "sum1", "mul1"),
                    {"threshold": Decimal("10")},
                ),
            ),
        )
        inst = fdef.instantiate()
        self.assertEqual(inst.warmup_bars, 2)
        ts = [BASE_NS + i * DAY_NS for i in range(4)]
        out = inst.evaluate_panel(
            {
                "px": {
                    "A": [Decimal("10"), Decimal("11"), Decimal("13"), Decimal("12")],
                    "B": [Decimal("20"), Decimal("19"), Decimal("18"), Decimal("21")],
                    "C": [Decimal("15"), Decimal("16"), Decimal("15"), Decimal("17")],
                },
                "amt": {
                    "A": [
                        Decimal("100"),
                        Decimal("112"),
                        Decimal("135"),
                        Decimal("120"),
                    ],
                    "B": [
                        Decimal("200"),
                        Decimal("190"),
                        Decimal("175"),
                        Decimal("215"),
                    ],
                    "C": [
                        Decimal("150"),
                        Decimal("162"),
                        Decimal("148"),
                        Decimal("172"),
                    ],
                },
                "vol": {
                    "A": [Decimal("10"), Decimal("10"), Decimal("10"), Decimal("10")],
                    "B": [Decimal("10"), Decimal("10"), Decimal("10"), Decimal("10")],
                    "C": [Decimal("10"), Decimal("10"), Decimal("10"), Decimal("10")],
                },
            },
            timestamps_ns=ts,
        )
        self.assertIsNotNone(out["A"][3])

    def test_rejects_negative_lag_cycles_ambiguous_aliases_dangling_and_bad_licenses(
        self,
    ) -> None:
        # 1. Negative lag -> FactorDagLookaheadError
        with self.assertRaises(FactorDagLookaheadError):
            DagNode("future_leak", "lag", ("close_px",), {"periods": -1})
        with self.assertRaises(FactorDagLookaheadError):
            DagNode("lead_leak", "lead", ("close_px",), {"periods": 1})
        # 2. Unknown / arbitrary operator -> UnsupportedOperatorError
        with self.assertRaises(UnsupportedOperatorError):
            DagNode("evil", "python_eval", ("close_px",))
        # 3. Internal DAG cycle -> FactorDagCycleError
        with self.assertRaises(FactorDagCycleError):
            self._make_factor_def(
                nodes=(
                    DagNode("a", "abs", ("b",)),
                    DagNode("b", "sign", ("a",)),
                ),
                output_node="b",
            )
        # 4. Ambiguous / colliding alias -> AmbiguousAliasError
        with self.assertRaises(AmbiguousAliasError):
            self._make_factor_def(
                nodes=(DagNode("close_px", "abs", ("close_px",)),),
                output_node="close_px",
            )
        # 5. Insufficient declared_warmup_bars -> FactorDagError
        with self.assertRaises(FactorDagError):
            self._make_factor_def(
                nodes=(DagNode("out", "rolling_mean", ("close_px",), {"window": 10}),),
                declared_warmup_bars=5,
            )

        # 6. Catalog dangling ref & incompatible license escalation.
        restricted_bars_env = _make_envelope(
            self.bars_ref,
            license_policy=_default_license(cross_device=True, hosted_colab=False),
        )
        escalating_factor = self._make_factor_def(
            nodes=(DagNode("out", "lag", ("close_px",), {"periods": 1}),),
            inputs=(
                FactorInputBinding(
                    "close_px", "dataset_column", self.bars_ref, "close_px"
                ),
            ),
            license_policy=_default_license(cross_device=True, hosted_colab=True),
        )
        empty_cat = CatalogIndex([escalating_factor.envelope])
        with self.assertRaises(DanglingReferenceError):
            validate_factor_dag_in_catalog(
                escalating_factor, empty_cat, at_ns=BASE_NS + 5 * DAY_NS
            )

        cat = CatalogIndex([restricted_bars_env, escalating_factor.envelope])
        with self.assertRaises(FactorLicenseError):
            validate_factor_dag_in_catalog(
                escalating_factor, cat, at_ns=BASE_NS + 5 * DAY_NS
            )


class FactorCorrelationMatrixContractsTests(unittest.TestCase):
    def _factor_ref(self, idx: int) -> ObjectRef:
        return ObjectRef("factor_panel", f"alpha/f_{idx}", 1, _digest(f"factor-{idx}"))

    def test_block_tiling_slice_planner_incremental_append_and_study_tracking(
        self,
    ) -> None:
        f0, f1, f2, f3, f4 = (self._factor_ref(i) for i in range(5))
        uni_ref = ObjectRef("dataset_bars", "us/universe_500", 1, _digest("uni"))
        ds_ref = ObjectRef("dataset_bars", "us/bars_1d", 1, _digest("ds"))

        # Initial 4-factor matrix with block_size=2 -> blocks (0,0), (0,1), (1,1).
        b00_bytes, b00_sha, b00_min = encode_correlation_tile_payload(
            [[Decimal("1"), Decimal("0.25")], [Decimal("0.25"), Decimal("1")]],
            [[120, 118], [118, 120]],
            is_diagonal_block=True,
            min_valid_pairs=30,
        )
        b01_bytes, b01_sha, b01_min = encode_correlation_tile_payload(
            [[Decimal("-0.10"), Decimal("0.40")], [Decimal("0.05"), Decimal("-0.30")]],
            [[115, 116], [114, 117]],
            is_diagonal_block=False,
            min_valid_pairs=30,
        )
        b11_bytes, b11_sha, b11_min = encode_correlation_tile_payload(
            [[Decimal("1"), Decimal("0.60")], [Decimal("0.60"), Decimal("1")]],
            [[119, 112], [112, 119]],
            is_diagonal_block=True,
            min_valid_pairs=30,
        )

        m_v1_ref = ObjectRef(
            "factor_corr_matrix", "corr/us_daily_spearman", 1, _digest("corr-v1")
        )
        m_v1_env = _make_envelope(
            m_v1_ref, dependencies=(f0, f1, f2, f3, uni_ref, ds_ref)
        )
        matrix_v1 = FactorCorrelationMatrix(
            envelope=m_v1_env,
            factor_refs=(f0, f1, f2, f3),
            universe_ref=uni_ref,
            window_start_ns=BASE_NS,
            window_end_ns=BASE_NS + 20 * DAY_NS,
            frequency="1d",
            target="factor_value",
            method="spearman",
            missing_pair_rule="pairwise_complete",
            min_valid_pairs=30,
            dataset_snapshot_refs=(ds_ref,),
            block_size=2,
            tiles={
                (0, 0): CorrelationTileDescriptor(
                    0, 0, b00_sha, (2, 2), b00_min, Decimal("0")
                ),
                (0, 1): CorrelationTileDescriptor(
                    0, 1, b01_sha, (2, 2), b01_min, Decimal("0.000001")
                ),
                (1, 1): CorrelationTileDescriptor(
                    1, 1, b11_sha, (2, 2), b11_min, Decimal("0")
                ),
            },
        )
        self.assertEqual(
            FactorCorrelationMatrix.decode_canonical(matrix_v1.encode_canonical()),
            matrix_v1,
        )

        # Block-slice lookup for [f3, f0] touches blocks 0 and 1, reconstructing symmetric 2x2 submatrix.
        plan = matrix_v1.plan_block_slice((f3, f0))
        self.assertEqual(plan.global_indices, (3, 0))
        self.assertEqual(
            [t.coords for t in plan.required_tiles], [(0, 0), (0, 1), (1, 1)]
        )
        sub = matrix_v1.extract_submatrix(
            (f3, f0),
            {(0, 0): b00_bytes, (0, 1): b01_bytes, (1, 1): b11_bytes},
        )
        self.assertEqual(
            sub,
            (
                (Decimal("1"), Decimal("0.40")),
                (Decimal("0.40"), Decimal("1")),
            ),
        )

        # Incremental append of f4 -> preserves (0,0), (0,1), (1,1) identically and adds (0,2), (1,2), (2,2).
        b02_bytes, b02_sha, b02_min = encode_correlation_tile_payload(
            [[Decimal("0.12")], [Decimal("-0.08")]],
            [[110], [111]],
            is_diagonal_block=False,
            min_valid_pairs=30,
        )
        b12_bytes, b12_sha, b12_min = encode_correlation_tile_payload(
            [[Decimal("0.22")], [Decimal("0.31")]],
            [[109], [108]],
            is_diagonal_block=False,
            min_valid_pairs=30,
        )
        b22_bytes, b22_sha, b22_min = encode_correlation_tile_payload(
            [[Decimal("1")]],
            [[120]],
            is_diagonal_block=True,
            min_valid_pairs=30,
        )
        m_v2_ref = ObjectRef(
            "factor_corr_matrix", "corr/us_daily_spearman", 2, _digest("corr-v2")
        )
        m_v2_env = _make_envelope(
            m_v2_ref, dependencies=(f0, f1, f2, f3, f4, uni_ref, ds_ref)
        )
        matrix_v2 = FactorCorrelationMatrix(
            envelope=m_v2_env,
            factor_refs=(f0, f1, f2, f3, f4),
            universe_ref=uni_ref,
            window_start_ns=BASE_NS,
            window_end_ns=BASE_NS + 20 * DAY_NS,
            frequency="1d",
            target="factor_value",
            method="spearman",
            missing_pair_rule="pairwise_complete",
            min_valid_pairs=30,
            dataset_snapshot_refs=(ds_ref,),
            block_size=2,
            tiles={
                (0, 0): matrix_v1.tiles[(0, 0)],
                (0, 1): matrix_v1.tiles[(0, 1)],
                (1, 1): matrix_v1.tiles[(1, 1)],
                (0, 2): CorrelationTileDescriptor(
                    0, 2, b02_sha, (2, 1), b02_min, Decimal("0")
                ),
                (1, 2): CorrelationTileDescriptor(
                    1, 2, b12_sha, (2, 1), b12_min, Decimal("0")
                ),
                (2, 2): CorrelationTileDescriptor(
                    2, 2, b22_sha, (1, 1), b22_min, Decimal("0")
                ),
            },
        )
        added_coords = validate_incremental_factor_append(matrix_v1, matrix_v2)
        self.assertEqual(added_coords, ((0, 2), (1, 2), (2, 2)))

        # Mutating an existing upper-triangular tile during append must fail!
        tampered_tiles = dict(matrix_v2.tiles)
        tampered_tiles[(0, 1)] = CorrelationTileDescriptor(
            0, 1, _digest("tampered"), (2, 2), b01_min, Decimal("0")
        )
        tampered_v2 = replace(matrix_v2, tiles=tampered_tiles)
        with self.assertRaises(IncrementalAppendError):
            validate_incremental_factor_append(matrix_v1, tampered_v2)

        # Reverse study reference tracking.
        study_a = ObjectRef("study_plan", "studies/combo_a", 1, _digest("sa"))
        study_b = ObjectRef("study_run", "studies/combo_b", 1, _digest("sb"))
        tracker = CorrelationReferenceTracker()
        tracker.record_consumption(
            matrix_v1,
            study_ref=study_a,
            query_factor_refs=(f0, f2),
            recorded_at_ns=BASE_NS + 21 * DAY_NS,
        )
        catalog = CatalogIndex(
            [
                m_v1_env,
                _make_envelope(study_b, dependencies=(m_v1_ref,)),
            ]
        )
        self.assertEqual(
            tracker.studies_for_matrix(m_v1_ref, catalog=catalog),
            (study_a, study_b),
        )

        # Lower-triangular tile coordinate or asymmetric diagonal tile is rejected.
        with self.assertRaises(CorrelationMatrixError):
            CorrelationTileDescriptor(2, 1, b01_sha, (2, 2), 100, Decimal("0"))


class ModelArtifactContractsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.feat_a = ObjectRef("factor_panel", "alpha/f_a", 1, _digest("fa"))
        self.feat_b = ObjectRef("factor_panel", "alpha/f_b", 1, _digest("fb"))
        self.emitted_ref = ObjectRef(
            "factor_panel", "alpha/mlp_candidate_v1", 1, _digest("emitted")
        )
        header_obj = {
            "layer0_weight": {
                "dtype": "F32",
                "shape": [2, 2],
                "data_offsets": [0, 16],
            }
        }
        header_bytes = json.dumps(header_obj, separators=(",", ":")).encode("utf-8")
        raw_tensor = b"\x00" * 16
        self.safetensors_bytes = (
            struct.pack("<Q", len(header_bytes)) + header_bytes + raw_tensor
        )
        self.weights_sha = format_sha256_digest(self.safetensors_bytes)

    def _valid_model(self, **overrides: object) -> ModelArtifact:
        model_ref = ObjectRef(
            "model_artifact", "models/mlp_alpha", "1.0.0", _digest("model-1")
        )
        model_env = _make_envelope(
            model_ref,
            as_of_ns=BASE_NS + 60 * DAY_NS,
            created_at_ns=BASE_NS + 61 * DAY_NS,
            dependencies=(self.feat_a, self.feat_b),
            outputs=(self.emitted_ref,),
        )
        kwargs: dict[str, object] = {
            "envelope": model_env,
            "feature_refs": (self.feat_a, self.feat_b),
            "label_spec": LabelSpec(
                target_id="fwd_ret_5d",
                horizon_bars=5,
                entry_latency_bars=1,
                purge_bars=6,
                embargo_bars=2,
                bar_duration_ns=DAY_NS,
            ),
            "preprocessing": (
                PreprocessingStep("s1", "impute_median", "train_only"),
                PreprocessingStep(
                    "s2",
                    "clip_range",
                    "train_only",
                    {"low": Decimal("-5"), "high": Decimal("5")},
                ),
            ),
            "architecture_id": "mlp_tabular_v1",
            "hyperparameters": {
                "hidden_dims": (64, 32),
                "dropout": Decimal("0.10"),
                "learning_rate": Decimal("0.001"),
                "l2_penalty": Decimal("0.0001"),
                "epochs": 25,
                "batch_size": 256,
            },
            "training_config": TrainingConfig(
                seed=42,
                train_window=TimeWindow(BASE_NS, BASE_NS + 30 * DAY_NS, 30),
                # Gap is 8 days == (purge_bars=6 + embargo_bars=2) * DAY_NS.
                val_window=TimeWindow(BASE_NS + 38 * DAY_NS, BASE_NS + 55 * DAY_NS, 17),
                compute_dtype="float32",
                deterministic_ops=True,
            ),
            "weights_format": "safetensors",
            "weights_relpath": "checkpoints/mlp_alpha_v1.safetensors",
            "weights_sha256": self.weights_sha,
            "evaluation_summary": EvaluationSummary(
                train_loss=Decimal("0.0124"),
                val_loss=Decimal("0.0131"),
                val_ic=Decimal("0.042"),
                val_rank_ic=Decimal("0.051"),
                val_icir=Decimal("0.68"),
                turnover_estimate=Decimal("0.22"),
                val_sample_count=8500,
                holdout_evaluated=False,
            ),
            "emitted_factor_ref": self.emitted_ref,
        }
        kwargs.update(overrides)
        return ModelArtifact(**kwargs)  # type: ignore[arg-type]

    def test_valid_safetensors_and_canonical_json_weights(self) -> None:
        artifact = self._valid_model()
        verify_safe_weights_bytes(
            self.safetensors_bytes,
            weights_format=artifact.weights_format,
            expected_sha256=artifact.weights_sha256,
        )
        self.assertEqual(
            ModelArtifact.decode_canonical(artifact.encode_canonical()),
            artifact,
        )

        json_weights = json.dumps(
            {
                "format": "canonical_json_weights.v1",
                "tensors": {
                    "coef": {"shape": [2, 1], "values": [["0.125"], ["-0.075"]]}
                },
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        json_sha = format_sha256_digest(json_weights)
        verify_safe_weights_bytes(
            json_weights,
            weights_format="canonical_json_weights",
            expected_sha256=json_sha,
        )

    def test_explicitly_rejects_pickle_pt_joblib_and_arbitrary_code_paths(self) -> None:
        for unsafe_fmt in (
            "pickle",
            ".pkl",
            ".pickle",
            "pytorch",
            ".pt",
            ".pth",
            "joblib",
            "cloudpickle",
            "dill",
        ):
            with self.assertRaises(UnsafeModelFormatError):
                self._valid_model(weights_format=unsafe_fmt)

        for unsafe_path in (
            "weights/model.pkl",
            "weights/model.pickle",
            "weights/model.pt",
            "weights/model.pth",
            "weights/model.joblib",
            "../escape/model.safetensors",
            "/etc/passwd.safetensors",
            "custom_module:load_fn.safetensors",
        ):
            with self.assertRaises(UnsafeModelFormatError):
                self._valid_model(weights_relpath=unsafe_path)

        # Reject arbitrary Python class/callable architecture_id.
        with self.assertRaises(UnsafeModelFormatError):
            self._valid_model(architecture_id="my_custom_pkg.models:Transformer")

        # Reject binary pickle protocol 4 bytes and ZIP/PyTorch (.pt) magic bytes even if renamed!
        pickle_bytes = b"\x80\x04\x95\x05\x00\x00\x00\x00\x00\x00\x00."
        with self.assertRaises(UnsafeModelFormatError):
            verify_safe_weights_bytes(
                pickle_bytes,
                weights_format="safetensors",
                expected_sha256=format_sha256_digest(pickle_bytes),
            )
        pt_zip_bytes = b"PK\x03\x04" + b"\x00" * 32
        with self.assertRaises(UnsafeModelFormatError):
            verify_safe_weights_bytes(
                pt_zip_bytes,
                weights_format="safetensors",
                expected_sha256=format_sha256_digest(pt_zip_bytes),
            )

    def test_rejects_cross_window_purge_embargo_and_preprocessing_leakage(self) -> None:
        # 1. purge_bars < horizon_bars + entry_latency_bars
        with self.assertRaises(LabelLeakageError):
            LabelSpec(
                target_id="fwd_ret_5d",
                horizon_bars=5,
                entry_latency_bars=1,
                purge_bars=5,  # needs >= 6!
                embargo_bars=1,
                bar_duration_ns=DAY_NS,
            )

        # 2. Validation window starting before purge + embargo gap completes after train_window.end_ns
        with self.assertRaises(LabelLeakageError):
            self._valid_model(
                training_config=TrainingConfig(
                    seed=42,
                    train_window=TimeWindow(BASE_NS, BASE_NS + 30 * DAY_NS, 30),
                    # Only 5 days gap instead of required 8 days!
                    val_window=TimeWindow(
                        BASE_NS + 35 * DAY_NS, BASE_NS + 50 * DAY_NS, 15
                    ),
                    compute_dtype="float32",
                )
            )

        # 3. Preprocessing fitted on full_sample instead of train_only
        with self.assertRaises(LabelLeakageError):
            PreprocessingStep("leak_norm", "cs_zscore", fit_scope="full_sample")

        # 4. Holdout evaluation attached to dev model artifact
        with self.assertRaises(HoldoutContaminationError):
            self._valid_model(
                evaluation_summary=EvaluationSummary(
                    train_loss=Decimal("0.01"),
                    val_loss=Decimal("0.02"),
                    val_ic=Decimal("0.03"),
                    val_rank_ic=Decimal("0.04"),
                    val_icir=Decimal("0.5"),
                    turnover_estimate=Decimal("0.2"),
                    val_sample_count=100,
                    holdout_evaluated=True,
                )
            )


if __name__ == "__main__":
    unittest.main()
