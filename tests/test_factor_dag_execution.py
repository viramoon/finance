"""Offline regressions for DAG order, live panels and Decimal pivot comparisons."""

from decimal import Decimal as D, Inexact, ROUND_DOWN, localcontext
from importlib.util import find_spec
import unittest
from unittest.mock import patch

from fertile_finance.core.object_ref import ObjectRef
from fertile_finance.core.research_dataset import DatasetContractError
from fertile_finance.domain import factor_dag
from fertile_finance.domain.factor_dag import (
    DagNode,
    FactorDagCycleError,
    FactorInputBinding,
)
from fertile_finance.domain.matrix_factor_mining import _evaluate_instance_vectorized
from fertile_finance.domain.matrix_operators import Operators
from test_matrix_factor_mining_and_corr import _digest, _make_factor_def


def definition(nodes, output="out", aliases=("x",)):
    ref = ObjectRef("dataset_bars", "synthetic/dag", 1, _digest("synthetic/dag"))
    return _make_factor_def(
        factor_id="synthetic/operators",
        dataset_ref=ref,
        inputs=tuple(FactorInputBinding(a, "dataset_column", ref, a) for a in aliases),
        nodes=nodes,
        output_node=output,
    )


def branched():
    return definition(
        (
            DagNode("out", "add", ("left", "right")),
            DagNode("right", "sub", ("shared", "x")),
            DagNode("left", "add", ("shared", "shared")),
            DagNode("shared", "lag", ("x",), {"periods": 1}),
            DagNode("dead", "sign", ("out",)),
            DagNode("tail", "abs", ("x",)),
            DagNode("other", "sign", ("tail",)),
        ),
        aliases=("x", "unused"),
    )


SERIES = (D(2), D(3), None, D(-1), D(0))
INPUTS = {"x": {"A": SERIES}, "unused": {"A": SERIES}}
EXPECTED = {"A": (None, D(3), None, None, D(-3))}


class FactorDagExecutionTest(unittest.TestCase):
    def test_reversed_deep_chain_and_cycle(self):
        chain = tuple(DagNode(f"n{i}", "abs", (f"n{i + 1}",)) for i in range(1499))
        dag = definition((*chain, DagNode("n1499", "abs", ("x",))), "n0")
        self.assertEqual(dag.nodes[0].node_id, "n1499")
        self.assertEqual(
            dag.instantiate().evaluate_panel(
                {"x": {"A": (D(-2),)}}, timestamps_ns=(1,)
            ),
            {"A": (D(2),)},
        )
        with self.assertRaisesRegex(FactorDagCycleError, "involving node 'n0'"):
            definition((*chain, DagNode("n1499", "abs", ("n0",))), "n0")

    def test_canonical_order_and_live_decimal_panels(self):
        dag = branched()
        order = ("shared", "left", "right", "out", "dead", "tail", "other")
        self.assertEqual(tuple(node.node_id for node in dag.nodes), order)
        self.assertEqual(
            dag.encode_canonical(),
            definition(dag.nodes, aliases=("x", "unused")).encode_canonical(),
        )
        instance = dag.instantiate()
        self.assertEqual(instance.warmup_bars, 1)
        evaluate = factor_dag._eval_dag_node
        before = {}

        def observe(**kwargs):
            before[kwargs["node"].node_id] = set(kwargs["tensors"])
            return evaluate(**kwargs)

        with patch.object(factor_dag, "_eval_dag_node", observe):
            result = instance.evaluate_panel(INPUTS, timestamps_ns=range(len(SERIES)))
        self.assertEqual(result, EXPECTED)
        self.assertEqual(
            before,
            {
                "shared": {"x"},
                "left": {"x", "shared"},
                "right": {"x", "shared", "left"},
                "out": {"x", "left", "right"},
                "dead": {"x", "out"},
                "tail": {"x", "out"},
                "other": {"out", "tail"},
            },
        )

    def test_unused_branch_still_raises(self):
        instance = definition(
            (
                DagNode("out", "abs", ("x",)),
                DagNode("bad", "safe_div", ("x", "x"), {"eps": D(-1)}),
            )
        ).instantiate()
        with self.assertRaisesRegex(DatasetContractError, "eps cannot be negative"):
            instance.evaluate_panel(
                {"x": {"A": SERIES}}, timestamps_ns=range(len(SERIES))
            )

    def test_neutralize_above_at_and_below_pivot_threshold(self):
        instance = definition(
            (DagNode("out", "neutralize", ("y", "x"), {"add_intercept": False}),),
            aliases=("x", "y"),
        ).instantiate()
        x = (D("1.00000000000000000000000000001e-12"), D("1e-12"), D("9e-13"), D(0))
        inputs = {
            "x": {"A": x, "B": (D(0),) * 4},
            "y": {"A": (D(1),) * 4, "B": (D(2),) * 4},
        }
        for precision in (3, 28, 34, 60):
            with self.subTest(precision=precision), localcontext(prec=precision) as ctx:
                ctx.traps[Inexact] = True
                self.assertEqual(
                    instance.evaluate_panel(inputs, timestamps_ns=range(4)),
                    {"A": (D(0), None, None, None), "B": (D(2), None, None, None)},
                )

    @unittest.skipUnless(find_spec("numpy"), "NumPy optional")
    def test_vector_result_rounding_is_local_to_the_panel(self):
        dag = definition((DagNode("out", "abs", ("x",)),))
        series = (D("-1.2345678901235"), D("1.2345678901245"), D("5e-13"), None)
        with localcontext(prec=3, rounding=ROUND_DOWN) as caller:
            caller.traps[Inexact] = True
            caller.clear_flags()
            result, _ = _evaluate_instance_vectorized(
                dag.instantiate(),
                {"x": {"A": series}},
                asset_ids=("A",),
                t_len=len(series),
                actual_backend="numpy",
                compute_dtype="float64",
                block_shape=(2, 1),
            )
            self.assertFalse(any(caller.flags.values()))
        self.assertEqual(
            tuple(map(str, result["A"])),
            ("1.234567890124", "1.234567890124", "0", "None"),
        )

    @unittest.skipUnless(find_spec("numpy"), "NumPy optional")
    def test_numpy_peak_includes_operands_before_release(self):
        for dtype, width in (("float32", 4), ("float64", 8)):
            result, peak = _evaluate_instance_vectorized(
                branched().instantiate(),
                INPUTS,
                asset_ids=("A",),
                t_len=len(SERIES),
                actual_backend="numpy",
                compute_dtype=dtype,
                block_shape=(2, 1),
            )
            self.assertEqual(result, EXPECTED)
            self.assertEqual(peak, 4 * len(SERIES) * width)

    @unittest.skipUnless(find_spec("numpy"), "NumPy optional")
    def test_input_preparation_can_be_the_peak(self):
        inputs = {name: {"A": SERIES} for name in ("x", "y", "z")}
        dag = definition((DagNode("out", "abs", ("x",)),), aliases=tuple(inputs))
        _, peak = _evaluate_instance_vectorized(
            dag.instantiate(),
            inputs,
            asset_ids=("A",),
            t_len=len(SERIES),
            actual_backend="numpy",
            compute_dtype="float64",
            block_shape=(2, 1),
        )
        self.assertEqual(peak, len(inputs) * len(SERIES) * 8)

    @unittest.skipUnless(find_spec("torch"), "CPU torch optional")
    def test_tensor_peak_and_output_used_later(self):
        instance = definition(
            (
                DagNode("shared", "rolling_sum", ("x",), {"window": 2}),
                DagNode("out", "rolling_mean", ("shared",), {"window": 2}),
                DagNode("dead", "ts_rank", ("shared",), {"window": 2}),
                DagNode("last", "cs_rank", ("out",)),
            )
        ).instantiate()
        inputs = {"x": {"A": (D(1), D(2), D(3), D(4))}}
        log = Operators()
        result, peak = _evaluate_instance_vectorized(
            instance,
            inputs,
            asset_ids=("A",),
            t_len=4,
            actual_backend="torch_cpu",
            compute_dtype="float64",
            block_shape=(2, 1),
            operators=log,
        )
        self.assertEqual(result, {"A": (None, None, D(4), D(6))})
        self.assertEqual(peak, 3 * 4 * 8)
        self.assertEqual(
            log.executed, {("torch_cpu", n.op) for n in instance.definition.nodes}
        )
        self.assertIsNone(log.peak_device_bytes)
