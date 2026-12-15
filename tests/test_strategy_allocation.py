"""Exact portfolio, cash and liquidity allocation at simultaneous limits."""

from fractions import Fraction
import unittest

from fertile_finance.domain.strategy_allocation import Limit, allocate

A, B, C = ("A", "r"), ("B", "r"), ("C", "r")
X, Y = ("A", "s"), ("B", "s")


def cap(reason, amount, *keys):
    return Limit(reason, Fraction(amount), dict.fromkeys(keys, Fraction(1)))


class AllocationTests(unittest.TestCase):
    def fill(self, claims, limits, *, priority=0, prices=None, weight=Fraction(1, 2)):
        costs = prices or dict.fromkeys("ABC", Fraction(1))
        before = [limit.available for limit in limits]
        result, reasons = allocate(
            claims,
            costs,
            {"r": 0, "s": priority},
            {"r": weight, "s": 1 - weight},
            limits,
        )
        self.assertEqual(result.keys(), claims.keys())
        self.assertEqual(
            reasons.keys(), {k for k, q in result.items() if q < claims[k]}
        )
        for available, limit in zip(before, limits, strict=True):
            consumed = sum(q * limit.unit_costs.get(k, 0) for k, q in result.items())
            self.assertEqual(limit.available, available - consumed)
            self.assertGreaterEqual(limit.available, 0)
        return result, reasons

    def test_partial_claims_delay_the_shared_limit(self):
        limits = [cap("a", 1, A), cap("b", 3, B), cap("all", 9, A, B, C)]
        self.assertEqual(
            self.fill({C: 10, B: 10, A: 10}, limits),
            ({A: 1, B: 3, C: 5}, {A: "a", B: "b", C: "all"}),
        )

    def test_tied_limits_keep_the_first_cause_even_at_zero(self):
        for amount in (0, 1):
            for first in ("gross", "asset"):
                limits = [cap("gross", 2 * amount, A, B), cap("asset", amount, A)]
                if first == "asset":
                    limits.reverse()
                self.assertEqual(
                    self.fill({B: 4, A: 4}, limits),
                    ({A: amount, B: amount}, {A: first, B: "gross"}),
                )
        self.assertEqual(
            self.fill({A: 1, Y: 3}, [cap("gross", 2, A, Y)]),
            ({A: 1, Y: 1}, {Y: "gross"}),
        )

    def test_round_all_floors_before_allocating_the_remainder(self):
        limits = [Limit("cash", Fraction(2), {A: Fraction(2), B: Fraction(1)})]
        self.assertEqual(
            self.fill(
                {A: 1, B: 2}, limits, prices={"A": Fraction(2), "B": Fraction(1)}
            ),
            ({A: 0, B: 1}, {A: "cash", B: "cash"}),
        )
        self.assertEqual(
            self.fill({X: 1, A: 1}, [cap("gross", 1, X, A)]),
            ({A: 1, X: 0}, {X: "gross"}),
        )

    def test_lower_priority_inherits_only_actual_whole_share_usage(self):
        limits = [cap("all", 5, Y, A), cap("local", Fraction(5, 2), A)]
        self.assertEqual(
            self.fill({Y: 10, A: 10}, limits, priority=1),
            ({A: 2, Y: 3}, {A: "local", Y: "all"}),
        )
        self.assertEqual(
            self.fill({B: 5, A: 5, Y: 3}, [cap("all", 3, B, Y, A)], priority=1),
            ({A: 2, B: 1, Y: 0}, {A: "all", B: "all", Y: "all"}),
        )

    def test_budget_weights_and_fractional_capacity_with_sparse_uses(self):
        self.assertEqual(
            self.fill(
                {A: 100, X: 100}, [cap("asset", 30, A, X)], weight=Fraction(1, 3)
            ),
            ({A: 10, X: 20}, {A: "asset", X: "asset"}),
        )
        limits = [cap("unused", 0, X), cap("cash", 200 - Fraction(1, 10**18), A, Y)]
        self.assertEqual(
            self.fill({A: 200, C: 1}, limits), ({A: 199, C: 1}, {A: "cash"})
        )
        self.assertEqual(self.fill({}, limits), ({}, {}))

    def test_shared_capacity_against_known_fractional_cutoffs(self):
        # Choose the saturation time first, then derive the gross limit from
        # closed-form shares. No stepwise allocator or heap is used as oracle.
        keys = [(str(i), recipe) for i in range(9) for recipe in ("r", "s")]
        claims = {key: i + 4 for i, key in enumerate(reversed(keys))}
        prices = {str(i): Fraction(100 + 19 * i, 100) for i in range(9)}
        weight = Fraction(1, 3)
        budgets = {"r": weight, "s": 1 - weight}
        ends = {
            recipe: sum(
                claims[key] * prices[key[0]] for key in keys if key[1] == recipe
            )
            / budget
            for recipe, budget in budgets.items()
        }
        units = {key: prices[key[0]] for key in keys}
        # Each recipe has an uncapped claim, so gross is reached exactly
        # at the chosen time even after the other recipe has finished.
        caps = {key: i % 7 for i, key in enumerate(keys) if i >= 2}
        for part in range(33):
            time = max(ends.values()) * part / 32
            wanted = {
                key: min(Fraction(q), q * time / ends[key[1]])
                for key, q in claims.items()
            }
            shares = {k: min(v, caps.get(k, v)) for k, v in wanted.items()}
            gross = sum((shares[k] * units[k] for k in keys), Fraction())
            expected = {k: int(shares[k]) for k in keys}
            remaining = gross - sum(expected[k] * units[k] for k in keys)
            for key in keys:
                if shares[key] > expected[key] and units[key] <= remaining:
                    expected[key] += 1
                    remaining -= units[key]
            causes = {
                k: "asset" if k in caps and caps[k] < wanted[k] else "gross"
                for k in keys
                if expected[k] < claims[k]
            }
            limits = [Limit("gross", gross, units)]
            limits.extend(cap("asset", q, key) for key, q in caps.items())
            with self.subTest(part=part):
                self.assertEqual(
                    self.fill(claims, limits, prices=prices, weight=weight),
                    (expected, causes),
                )

    def test_staggered_caps_do_not_rescan_unrelated_constraints(self):
        class Costs(dict):
            reads = 0

            def items(self):
                Costs.reads += 1
                return super().items()

        keys = [(f"asset-{i}", "r") for i in range(256)]
        claims = dict.fromkeys(keys, 300)
        prices = {asset: Fraction(1) for asset, _ in keys}
        # Leave enough capacity for every independent cap except the last two.
        limits = [
            Limit("asset", Fraction(i), Costs({key: Fraction(1)}))
            for i, key in enumerate(keys)
        ]
        limits.append(cap("gross", sum(range(len(keys))) - 3, *keys))
        quantities, _ = self.fill(claims, limits, prices=prices)
        self.assertEqual([quantities[k] for k in keys], [*range(254), 253, 253])
        self.assertLessEqual(Costs.reads, 4 * len(keys))
