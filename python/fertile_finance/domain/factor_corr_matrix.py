"""Independently versioned symmetric block-tiled factor correlation matrix contracts."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType
from typing import Any

from ..core.epoch import unix_nanos
from ..core.object_ref import (
    CatalogIndex,
    CatalogIntegrityError,
    Envelope,
    ObjectContractError,
    ObjectRef,
    check_prefixed_sha256,
    format_sha256_digest,
)
from ..core.research_dataset import (
    DATASET_KINDS,
    format_exact_decimal,
    parse_exact_decimal,
)
from ..core.research_plan import check_int, decode, encode


FACTOR_CORR_MATRIX_SCHEMA = "factor-corr-matrix.v1"

CORR_FREQUENCIES: tuple[str, ...] = ("1d", "1m")
CORR_TARGETS: tuple[str, ...] = ("factor_value", "factor_return")
CORR_METHODS: tuple[str, ...] = ("pearson", "spearman")
MISSING_PAIR_RULES: tuple[str, ...] = (
    "pairwise_complete",
    "listwise_complete",
    "cross_section_intersection",
)
FACTOR_REF_KINDS: tuple[str, ...] = ("factor_definition", "factor_panel")
STUDY_CONSUMER_KINDS: tuple[str, ...] = (
    "study_plan",
    "study_run",
    "model_artifact",
    "strategy_template",
    "strategy_binding",
    "backtest_report",
)


class CorrelationMatrixError(ObjectContractError):
    """Base violation for factor-corr-matrix.v1 contracts, tiles, or incremental append rules."""


class IncrementalAppendError(CorrelationMatrixError):
    """Appending factors mutated existing factor ordering, config, or upper-triangular tiles."""


@dataclass(frozen=True)
class CorrelationTileDescriptor:
    """Metadata and digest commitment for one upper-triangular (row_block <= col_block) tile."""

    row_block: int
    col_block: int
    sha256: str
    shape: tuple[int, int]
    min_pairs: int
    max_abs_diff: Decimal

    def __post_init__(self) -> None:
        check_int(self.row_block, low=0, high=100_000)
        check_int(self.col_block, low=0, high=100_000)
        if self.row_block > self.col_block:
            raise CorrelationMatrixError(
                f"Upper-triangular storage requires row_block <= col_block, got ({self.row_block}, {self.col_block})"
            )
        normalized_sha = format_sha256_digest(self.sha256)
        check_prefixed_sha256(normalized_sha, field_name="tile sha256")
        object.__setattr__(self, "sha256", normalized_sha)

        if not isinstance(self.shape, tuple) or len(self.shape) != 2:
            raise CorrelationMatrixError("Tile shape must be a 2-tuple (rows, cols)")
        rows, cols = self.shape
        check_int(rows, low=1, high=16_384)
        check_int(cols, low=1, high=16_384)
        check_int(self.min_pairs, low=0, high=1_000_000_000)
        diff = parse_exact_decimal(
            self.max_abs_diff,
            field_name="max_abs_diff",
            allow_negative=False,
            allow_zero=True,
        )
        object.__setattr__(self, "max_abs_diff", diff)

    @property
    def coords(self) -> tuple[int, int]:
        return (self.row_block, self.col_block)

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_block": self.row_block,
            "col_block": self.col_block,
            "sha256": self.sha256,
            "shape": [self.shape[0], self.shape[1]],
            "min_pairs": self.min_pairs,
            "max_abs_diff": format_exact_decimal(self.max_abs_diff),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "CorrelationTileDescriptor":
        expected = {
            "row_block",
            "col_block",
            "sha256",
            "shape",
            "min_pairs",
            "max_abs_diff",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise CorrelationMatrixError("Invalid CorrelationTileDescriptor keys")
        shape_raw = raw["shape"]
        if not isinstance(shape_raw, list) or len(shape_raw) != 2:
            raise CorrelationMatrixError("Tile shape must be a 2-element list")
        return cls(
            row_block=raw["row_block"],
            col_block=raw["col_block"],
            sha256=raw["sha256"],
            shape=(shape_raw[0], shape_raw[1]),
            min_pairs=raw["min_pairs"],
            max_abs_diff=parse_exact_decimal(
                raw["max_abs_diff"],
                field_name="max_abs_diff",
                allow_negative=False,
                allow_zero=True,
            ),
        )


def encode_correlation_tile_payload(
    values: Sequence[Sequence[Decimal | str | int | None]],
    pair_counts: Sequence[Sequence[int]],
    *,
    is_diagonal_block: bool,
    min_valid_pairs: int,
) -> tuple[bytes, str, int]:
    """Validate and canonically serialize a 2D correlation tile, returning (bytes, sha256, min_pairs)."""
    check_int(min_valid_pairs, low=2, high=1_000_000_000)
    rows = len(values)
    if rows == 0 or len(pair_counts) != rows:
        raise CorrelationMatrixError(
            "Tile values and pair_counts must have identical non-zero row count"
        )
    cols = len(values[0])
    if cols == 0:
        raise CorrelationMatrixError("Tile columns must be non-empty")
    if is_diagonal_block and rows != cols:
        raise CorrelationMatrixError("Diagonal correlation tile must be square")

    parsed_grid: list[list[Decimal | None]] = []
    serialized_grid: list[list[str | None]] = []
    counts_grid: list[list[int]] = []
    observed_min_pairs: int | None = None

    for r in range(rows):
        v_row = values[r]
        c_row = pair_counts[r]
        if len(v_row) != cols or len(c_row) != cols:
            raise CorrelationMatrixError("Ragged correlation tile rows")
        p_row: list[Decimal | None] = []
        s_row: list[str | None] = []
        cnt_row: list[int] = []
        for c in range(cols):
            cnt = c_row[c]
            check_int(cnt, low=0, high=1_000_000_000)
            observed_min_pairs = (
                cnt if observed_min_pairs is None else min(observed_min_pairs, cnt)
            )
            raw_v = v_row[c]
            if cnt < min_valid_pairs:
                if raw_v is not None:
                    raise CorrelationMatrixError(
                        f"Cell ({r}, {c}) has pair_count={cnt} < min_valid_pairs={min_valid_pairs} and must be None"
                    )
                p_row.append(None)
                s_row.append(None)
            elif raw_v is None:
                p_row.append(None)
                s_row.append(None)
            else:
                dec = parse_exact_decimal(
                    raw_v,
                    field_name=f"corr[{r},{c}]",
                    allow_negative=True,
                    allow_zero=True,
                )
                if dec < Decimal("-1") or dec > Decimal("1"):
                    raise CorrelationMatrixError(
                        f"Correlation value {dec} at ({r}, {c}) outside [-1, 1]"
                    )
                p_row.append(dec)
                s_row.append(format_exact_decimal(dec))
            cnt_row.append(cnt)
        parsed_grid.append(p_row)
        serialized_grid.append(s_row)
        counts_grid.append(cnt_row)

    if is_diagonal_block:
        for r in range(rows):
            if counts_grid[r][r] >= min_valid_pairs and parsed_grid[r][r] != Decimal(
                "1"
            ):
                raise CorrelationMatrixError(
                    f"Diagonal correlation entry ({r}, {r}) must equal 1 when valid, got {parsed_grid[r][r]}"
                )
            for c in range(r + 1, cols):
                if (
                    parsed_grid[r][c] != parsed_grid[c][r]
                    or counts_grid[r][c] != counts_grid[c][r]
                ):
                    raise CorrelationMatrixError(
                        f"Diagonal tile asymmetry between ({r}, {c}) and ({c}, {r})"
                    )

    payload_bytes = encode(
        {
            "shape": [rows, cols],
            "values": serialized_grid,
            "pair_counts": counts_grid,
        }
    )
    return (
        payload_bytes,
        format_sha256_digest(payload_bytes),
        observed_min_pairs or 0,
    )


@dataclass(frozen=True)
class TileSliceNeed:
    """One upper-triangular tile read operation in a block-slice query plan."""

    tile_coords: tuple[int, int]
    tile_sha256: str
    local_rows: tuple[int, ...]
    local_cols: tuple[int, ...]
    requires_transpose: bool


@dataclass(frozen=True)
class BlockSlicePlan:
    """Deterministic tile retrieval plan for a requested subset of factors."""

    matrix_ref: ObjectRef
    requested_factors: tuple[ObjectRef, ...]
    global_indices: tuple[int, ...]
    required_tiles: tuple[CorrelationTileDescriptor, ...]
    read_operations: tuple[TileSliceNeed, ...]


@dataclass(frozen=True)
class FactorCorrelationMatrix:
    """Independently versioned symmetric block-tiled factor correlation matrix (`factor-corr-matrix.v1`)."""

    envelope: Envelope
    factor_refs: tuple[ObjectRef, ...]
    universe_ref: ObjectRef
    window_start_ns: int
    window_end_ns: int
    frequency: str
    target: str
    method: str
    missing_pair_rule: str
    min_valid_pairs: int
    dataset_snapshot_refs: tuple[ObjectRef, ...]
    block_size: int
    tiles: Mapping[tuple[int, int], CorrelationTileDescriptor]
    max_allowed_abs_diff: Decimal = Decimal("1e-5")
    schema_version: str = FACTOR_CORR_MATRIX_SCHEMA

    def __post_init__(self) -> None:
        if self.schema_version != FACTOR_CORR_MATRIX_SCHEMA:
            raise CorrelationMatrixError(
                f"Expected schema_version {FACTOR_CORR_MATRIX_SCHEMA!r}"
            )
        if not isinstance(self.envelope, Envelope):
            raise CorrelationMatrixError("envelope must be an Envelope")
        if self.envelope.ref.kind != "factor_corr_matrix":
            raise CorrelationMatrixError(
                f"Expected envelope ref.kind='factor_corr_matrix', got {self.envelope.ref.kind!r}"
            )

        factors = tuple(self.factor_refs)
        if not factors:
            raise CorrelationMatrixError(
                "factor_refs must contain at least one factor ObjectRef"
            )
        seen_slots: set[tuple[str, str, str]] = set()
        for ref in factors:
            if not isinstance(ref, ObjectRef) or ref.kind not in FACTOR_REF_KINDS:
                raise CorrelationMatrixError(
                    "factor_refs entries must be factor_definition or factor_panel ObjectRefs"
                )
            if ref.identity_slot in seen_slots:
                raise CorrelationMatrixError(
                    f"Duplicate factor {ref.canonical_uri} in ordered factor_refs"
                )
            seen_slots.add(ref.identity_slot)
        object.__setattr__(self, "factor_refs", factors)

        if not isinstance(self.universe_ref, ObjectRef):
            raise CorrelationMatrixError("universe_ref must be an ObjectRef")

        unix_nanos(self.window_start_ns)
        unix_nanos(self.window_end_ns)
        if self.window_start_ns >= self.window_end_ns:
            raise CorrelationMatrixError(
                "window_start_ns must strictly precede window_end_ns"
            )
        if self.window_end_ns > self.envelope.as_of_ns:
            raise CorrelationMatrixError(
                "window_end_ns cannot exceed envelope.as_of_ns"
            )

        if self.frequency not in CORR_FREQUENCIES:
            raise CorrelationMatrixError(f"frequency must be one of {CORR_FREQUENCIES}")
        if self.target not in CORR_TARGETS:
            raise CorrelationMatrixError(f"target must be one of {CORR_TARGETS}")
        if self.method not in CORR_METHODS:
            raise CorrelationMatrixError(f"method must be one of {CORR_METHODS}")
        if self.missing_pair_rule not in MISSING_PAIR_RULES:
            raise CorrelationMatrixError(
                f"missing_pair_rule must be one of {MISSING_PAIR_RULES}"
            )
        check_int(self.min_valid_pairs, low=2, high=1_000_000_000)
        check_int(self.block_size, low=1, high=4_096)

        tol = parse_exact_decimal(
            self.max_allowed_abs_diff,
            field_name="max_allowed_abs_diff",
            allow_negative=False,
            allow_zero=True,
        )
        object.__setattr__(self, "max_allowed_abs_diff", tol)

        ds_refs = tuple(self.dataset_snapshot_refs)
        if not ds_refs:
            raise CorrelationMatrixError("dataset_snapshot_refs must be non-empty")
        for ref in ds_refs:
            if not isinstance(ref, ObjectRef) or ref.kind not in DATASET_KINDS:
                raise CorrelationMatrixError(
                    "dataset_snapshot_refs entries must be dataset ObjectRefs"
                )
        object.__setattr__(self, "dataset_snapshot_refs", ds_refs)

        dep_map = {dep.identity_slot: dep.digest for dep in self.envelope.dependencies}
        for required_ref in (*factors, self.universe_ref, *ds_refs):
            if dep_map.get(required_ref.identity_slot) != required_ref.digest:
                raise CatalogIntegrityError(
                    f"Referenced object {required_ref.canonical_uri} missing from envelope.dependencies"
                )

        if not isinstance(self.tiles, Mapping):
            raise CorrelationMatrixError(
                "tiles must be a mapping of (row_block, col_block) -> descriptor"
            )
        num_factors = len(factors)
        num_blocks = (num_factors + self.block_size - 1) // self.block_size
        expected_coords = {
            (i, j) for i in range(num_blocks) for j in range(i, num_blocks)
        }
        if set(self.tiles.keys()) != expected_coords:
            raise CorrelationMatrixError(
                f"Tile coordinates mismatch: expected complete upper triangle for {num_blocks} blocks"
            )

        ordered_tiles: dict[tuple[int, int], CorrelationTileDescriptor] = {}
        for i in range(num_blocks):
            expected_rows = min(self.block_size, num_factors - i * self.block_size)
            for j in range(i, num_blocks):
                expected_cols = min(self.block_size, num_factors - j * self.block_size)
                desc = self.tiles[(i, j)]
                if not isinstance(desc, CorrelationTileDescriptor):
                    raise CorrelationMatrixError(
                        "Tile entry must be CorrelationTileDescriptor"
                    )
                if desc.coords != (i, j):
                    raise CorrelationMatrixError(
                        f"Tile descriptor coordinates {desc.coords} != key {(i, j)}"
                    )
                if desc.shape != (expected_rows, expected_cols):
                    raise CorrelationMatrixError(
                        f"Tile {(i, j)} shape {desc.shape} != expected {(expected_rows, expected_cols)}"
                    )
                if desc.max_abs_diff > tol:
                    raise CorrelationMatrixError(
                        f"Tile {(i, j)} max_abs_diff={desc.max_abs_diff} exceeds allowed tolerance {tol}"
                    )
                ordered_tiles[(i, j)] = desc
        object.__setattr__(self, "tiles", MappingProxyType(ordered_tiles))

    @property
    def num_factors(self) -> int:
        return len(self.factor_refs)

    @property
    def num_blocks(self) -> int:
        return (self.num_factors + self.block_size - 1) // self.block_size

    def plan_block_slice(
        self, query_factor_refs: Sequence[ObjectRef]
    ) -> BlockSlicePlan:
        """Compute minimal upper-triangular tile fetch plan for any ordered subset of factors."""
        requested = tuple(query_factor_refs)
        if not requested:
            raise CorrelationMatrixError("query_factor_refs must be non-empty")
        index_by_ref = {ref: idx for idx, ref in enumerate(self.factor_refs)}
        global_indices: list[int] = []
        seen: set[ObjectRef] = set()
        for ref in requested:
            if not isinstance(ref, ObjectRef):
                raise CorrelationMatrixError(
                    "query_factor_refs must contain ObjectRefs"
                )
            if ref in seen:
                raise CorrelationMatrixError(
                    f"Duplicate query factor {ref.canonical_uri}"
                )
            if ref not in index_by_ref:
                raise KeyError(
                    f"Factor {ref.canonical_uri} is not present in correlation matrix {self.envelope.ref.canonical_uri}"
                )
            seen.add(ref)
            global_indices.append(index_by_ref[ref])

        # Group requested indices by block index -> ordered intra-block local offsets.
        block_to_offsets: dict[int, list[int]] = {}
        for g_idx in global_indices:
            b_idx = g_idx // self.block_size
            off = g_idx % self.block_size
            block_to_offsets.setdefault(b_idx, []).append(off)
        for b_idx in block_to_offsets:
            block_to_offsets[b_idx] = sorted(set(block_to_offsets[b_idx]))

        touched_blocks = sorted(block_to_offsets)
        needed_descriptors: list[CorrelationTileDescriptor] = []
        operations: list[TileSliceNeed] = []
        for idx_a, b_r in enumerate(touched_blocks):
            for b_c in touched_blocks[idx_a:]:
                tile = self.tiles[(b_r, b_c)]
                needed_descriptors.append(tile)
                operations.append(
                    TileSliceNeed(
                        tile_coords=(b_r, b_c),
                        tile_sha256=tile.sha256,
                        local_rows=tuple(block_to_offsets[b_r]),
                        local_cols=tuple(block_to_offsets[b_c]),
                        requires_transpose=(b_r != b_c),
                    )
                )

        return BlockSlicePlan(
            matrix_ref=self.envelope.ref,
            requested_factors=requested,
            global_indices=tuple(global_indices),
            required_tiles=tuple(needed_descriptors),
            read_operations=tuple(operations),
        )

    def extract_submatrix(
        self,
        query_factor_refs: Sequence[ObjectRef],
        loaded_tile_bytes: Mapping[tuple[int, int], bytes],
    ) -> tuple[tuple[Decimal | None, ...], ...]:
        """Verify tile SHA-256 digests and assemble symmetric (M x M) submatrix from planned tiles."""
        plan = self.plan_block_slice(query_factor_refs)
        decoded_tiles: dict[tuple[int, int], list[list[Decimal | None]]] = {}
        for tile in plan.required_tiles:
            if tile.coords not in loaded_tile_bytes:
                raise CorrelationMatrixError(
                    f"Missing required tile payload for {tile.coords}"
                )
            raw_bytes = loaded_tile_bytes[tile.coords]
            actual_sha = format_sha256_digest(raw_bytes)
            if actual_sha != tile.sha256:
                raise CorrelationMatrixError(
                    f"Tile {tile.coords} SHA-256 mismatch: expected {tile.sha256}, got {actual_sha}"
                )
            parsed = decode(raw_bytes)
            if not isinstance(parsed, dict) or not isinstance(
                parsed.get("values"), list
            ):
                raise CorrelationMatrixError(
                    f"Malformed tile payload for {tile.coords}"
                )
            grid: list[list[Decimal | None]] = []
            for row in parsed["values"]:
                grid.append(
                    [
                        None
                        if cell is None
                        else parse_exact_decimal(
                            cell,
                            field_name="tile_cell",
                            allow_negative=True,
                            allow_zero=True,
                        )
                        for cell in row
                    ]
                )
            decoded_tiles[tile.coords] = grid

        m = len(plan.global_indices)
        sub: list[list[Decimal | None]] = [[None] * m for _ in range(m)]
        for r_pos, g_r in enumerate(plan.global_indices):
            b_r, off_r = divmod(g_r, self.block_size)
            for c_pos, g_c in enumerate(plan.global_indices):
                b_c, off_c = divmod(g_c, self.block_size)
                if b_r <= b_c:
                    sub[r_pos][c_pos] = decoded_tiles[(b_r, b_c)][off_r][off_c]
                else:
                    sub[r_pos][c_pos] = decoded_tiles[(b_c, b_r)][off_c][off_r]
        return tuple(tuple(row) for row in sub)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "envelope": self.envelope.to_dict(),
            "factor_refs": [r.to_dict() for r in self.factor_refs],
            "universe_ref": self.universe_ref.to_dict(),
            "window_start_ns": self.window_start_ns,
            "window_end_ns": self.window_end_ns,
            "frequency": self.frequency,
            "target": self.target,
            "method": self.method,
            "missing_pair_rule": self.missing_pair_rule,
            "min_valid_pairs": self.min_valid_pairs,
            "max_allowed_abs_diff": format_exact_decimal(self.max_allowed_abs_diff),
            "dataset_snapshot_refs": [r.to_dict() for r in self.dataset_snapshot_refs],
            "block_size": self.block_size,
            "tiles": [self.tiles[coords].to_dict() for coords in sorted(self.tiles)],
        }

    def encode_canonical(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "FactorCorrelationMatrix":
        expected = {
            "schema_version",
            "envelope",
            "factor_refs",
            "universe_ref",
            "window_start_ns",
            "window_end_ns",
            "frequency",
            "target",
            "method",
            "missing_pair_rule",
            "min_valid_pairs",
            "max_allowed_abs_diff",
            "dataset_snapshot_refs",
            "block_size",
            "tiles",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            raise CorrelationMatrixError("Invalid FactorCorrelationMatrix keys")
        if not isinstance(raw["tiles"], list):
            raise CorrelationMatrixError("tiles must be a list of tile descriptors")
        tile_map: dict[tuple[int, int], CorrelationTileDescriptor] = {}
        for item in raw["tiles"]:
            desc = CorrelationTileDescriptor.from_dict(item)
            if desc.coords in tile_map:
                raise CorrelationMatrixError(f"Duplicate tile coords {desc.coords}")
            tile_map[desc.coords] = desc
        return cls(
            schema_version=raw["schema_version"],
            envelope=Envelope.from_dict(raw["envelope"]),
            factor_refs=tuple(ObjectRef.from_dict(x) for x in raw["factor_refs"]),
            universe_ref=ObjectRef.from_dict(raw["universe_ref"]),
            window_start_ns=raw["window_start_ns"],
            window_end_ns=raw["window_end_ns"],
            frequency=raw["frequency"],
            target=raw["target"],
            method=raw["method"],
            missing_pair_rule=raw["missing_pair_rule"],
            min_valid_pairs=raw["min_valid_pairs"],
            max_allowed_abs_diff=parse_exact_decimal(
                raw["max_allowed_abs_diff"],
                field_name="max_allowed_abs_diff",
                allow_negative=False,
                allow_zero=True,
            ),
            dataset_snapshot_refs=tuple(
                ObjectRef.from_dict(x) for x in raw["dataset_snapshot_refs"]
            ),
            block_size=raw["block_size"],
            tiles=tile_map,
        )

    @classmethod
    def decode_canonical(cls, data: bytes) -> "FactorCorrelationMatrix":
        raw = decode(data)
        if not isinstance(raw, dict):
            raise CorrelationMatrixError(
                "Expected canonical JSON FactorCorrelationMatrix"
            )
        return cls.from_dict(raw)


def validate_incremental_factor_append(
    previous: FactorCorrelationMatrix,
    updated: FactorCorrelationMatrix,
    *,
    boundary_tile_bytes: tuple[
        Mapping[tuple[int, int], bytes], Mapping[tuple[int, int], bytes]
    ]
    | None = None,
) -> tuple[tuple[int, int], ...]:
    """Validate an incremental factor append, proving existing upper-triangular tiles are preserved.

    Returns the sorted tuple of newly added or grown boundary tile coordinates.
    """
    raw_pair: tuple[object, object] = (previous, updated)
    if not isinstance(raw_pair[0], FactorCorrelationMatrix) or not isinstance(
        raw_pair[1], FactorCorrelationMatrix
    ):
        raise IncrementalAppendError("Expected FactorCorrelationMatrix instances")

    if previous.envelope.ref.id != updated.envelope.ref.id:
        raise IncrementalAppendError(
            "Incremental append must share the same matrix logical id"
        )
    if previous.envelope.ref.version_key == updated.envelope.ref.version_key:
        raise IncrementalAppendError(
            "Appended correlation matrix must publish a distinct new version"
        )
    if previous.envelope.ref.digest == updated.envelope.ref.digest:
        raise IncrementalAppendError(
            "Appended correlation matrix must have a distinct envelope ref digest"
        )

    for attr in (
        "universe_ref",
        "window_start_ns",
        "window_end_ns",
        "frequency",
        "target",
        "method",
        "missing_pair_rule",
        "min_valid_pairs",
        "dataset_snapshot_refs",
        "block_size",
    ):
        if getattr(previous, attr) != getattr(updated, attr):
            raise IncrementalAppendError(
                f"Incremental append cannot alter matrix configuration field {attr!r}"
            )

    old_count = previous.num_factors
    new_count = updated.num_factors
    if new_count <= old_count:
        raise IncrementalAppendError(
            f"Incremental append requires new factor count ({new_count}) > previous ({old_count})"
        )
    if updated.factor_refs[:old_count] != previous.factor_refs:
        raise IncrementalAppendError(
            "Incremental append must preserve existing factor_refs prefix in exact order"
        )

    full_old_blocks = old_count // previous.block_size
    for i in range(full_old_blocks):
        for j in range(i, full_old_blocks):
            old_tile = previous.tiles[(i, j)]
            new_tile = updated.tiles[(i, j)]
            if (
                old_tile.sha256 != new_tile.sha256
                or old_tile.shape != new_tile.shape
                or old_tile.min_pairs != new_tile.min_pairs
            ):
                raise IncrementalAppendError(
                    f"Existing complete upper-triangular tile {(i, j)} was mutated during append"
                )

    # If previous ended on a partial block and raw boundary tile payloads are provided,
    # verify the top-left sub-blocks match cell-for-cell as well.
    if old_count % previous.block_size != 0 and boundary_tile_bytes is not None:
        old_bytes_map, new_bytes_map = boundary_tile_bytes
        tail_block = full_old_blocks
        old_tail_len = old_count - tail_block * previous.block_size
        for i in range(tail_block + 1):
            coords = (i, tail_block)
            if coords in old_bytes_map and coords in new_bytes_map:
                old_grid = decode(old_bytes_map[coords])["values"]
                new_grid = decode(new_bytes_map[coords])["values"]
                rows_to_check = old_tail_len if i == tail_block else previous.block_size
                for r in range(rows_to_check):
                    if new_grid[r][:old_tail_len] != old_grid[r][:old_tail_len]:
                        raise IncrementalAppendError(
                            f"Partial boundary tile {coords} mutated historical cells at row {r}"
                        )

    changed_or_added: list[tuple[int, int]] = []
    for coords, desc in sorted(updated.tiles.items()):
        old_desc = previous.tiles.get(coords)
        if old_desc is None or old_desc.sha256 != desc.sha256:
            changed_or_added.append(coords)
    return tuple(changed_or_added)


@dataclass(frozen=True)
class StudyMatrixReference:
    """Audit record linking a downstream study/strategy consumer to a correlation matrix slice."""

    study_ref: ObjectRef
    matrix_ref: ObjectRef
    consumed_factors: tuple[ObjectRef, ...]
    consumed_tiles: tuple[tuple[int, int], ...]
    recorded_at_ns: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.study_ref, ObjectRef)
            or self.study_ref.kind not in STUDY_CONSUMER_KINDS
        ):
            raise CorrelationMatrixError(
                f"study_ref kind must be in {STUDY_CONSUMER_KINDS}"
            )
        if (
            not isinstance(self.matrix_ref, ObjectRef)
            or self.matrix_ref.kind != "factor_corr_matrix"
        ):
            raise CorrelationMatrixError(
                "matrix_ref must have kind='factor_corr_matrix'"
            )
        factors = tuple(self.consumed_factors)
        if not factors:
            raise CorrelationMatrixError("consumed_factors must be non-empty")
        object.__setattr__(self, "consumed_factors", factors)
        tiles = tuple(sorted(set(self.consumed_tiles)))
        if not tiles:
            raise CorrelationMatrixError("consumed_tiles must be non-empty")
        object.__setattr__(self, "consumed_tiles", tiles)
        unix_nanos(self.recorded_at_ns)


class CorrelationReferenceTracker:
    """Reverse study reference tracker preventing orphaned retirement of consumed matrices."""

    def __init__(self) -> None:
        self._by_matrix: dict[
            tuple[str, str, str], dict[tuple[str, str, str], StudyMatrixReference]
        ] = {}

    def record_consumption(
        self,
        matrix: FactorCorrelationMatrix,
        *,
        study_ref: ObjectRef,
        query_factor_refs: Sequence[ObjectRef],
        recorded_at_ns: int,
    ) -> StudyMatrixReference:
        plan = matrix.plan_block_slice(query_factor_refs)
        record = StudyMatrixReference(
            study_ref=study_ref,
            matrix_ref=matrix.envelope.ref,
            consumed_factors=plan.requested_factors,
            consumed_tiles=tuple(t.coords for t in plan.required_tiles),
            recorded_at_ns=recorded_at_ns,
        )
        bucket = self._by_matrix.setdefault(matrix.envelope.ref.identity_slot, {})
        prior = bucket.get(study_ref.identity_slot)
        if prior is not None and prior.study_ref.digest != study_ref.digest:
            raise CorrelationMatrixError(
                f"Conflicting study digest for {study_ref.identity_slot}"
            )
        bucket[study_ref.identity_slot] = record
        return record

    def studies_for_matrix(
        self, matrix_ref: ObjectRef, *, catalog: CatalogIndex | None = None
    ) -> tuple[ObjectRef, ...]:
        """Return all downstream studies referencing matrix_ref across tracker and CatalogIndex."""
        if (
            not isinstance(matrix_ref, ObjectRef)
            or matrix_ref.kind != "factor_corr_matrix"
        ):
            raise CorrelationMatrixError("Expected a factor_corr_matrix ObjectRef")
        refs_by_slot: dict[tuple[str, str, str], ObjectRef] = {}
        for slot, rec in self._by_matrix.get(matrix_ref.identity_slot, {}).items():
            if rec.matrix_ref.digest == matrix_ref.digest:
                refs_by_slot[slot] = rec.study_ref
        if catalog is not None and catalog.get(matrix_ref) is not None:
            for consumer in catalog.reverse_consumers(matrix_ref, transitive=False):
                if consumer.kind in STUDY_CONSUMER_KINDS:
                    refs_by_slot[consumer.identity_slot] = consumer
        ordered = sorted(refs_by_slot.values(), key=ObjectRef.sort_key)
        return tuple(ordered)

    def records_for_matrix(
        self, matrix_ref: ObjectRef
    ) -> tuple[StudyMatrixReference, ...]:
        bucket = self._by_matrix.get(matrix_ref.identity_slot, {})
        matched = [
            rec for rec in bucket.values() if rec.matrix_ref.digest == matrix_ref.digest
        ]
        matched.sort(key=lambda r: r.study_ref.sort_key())
        return tuple(matched)
