"""A deterministic, three-head research model. Only generated prices are used here."""

from copy import deepcopy
from decimal import Decimal, localcontext
from importlib import import_module, util
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.domain import hosted_neural as nn
from fertile_finance.domain import hosted_neural_kernel as kernel


class Model(unittest.TestCase):
    def setUp(self):
        self.x = [Decimal(120 + (i % 6) * 2 + i // 7) for i in range(72)]
        self.config: dict = dict(
            train_bars=48,
            validation_bars=21,
            purge_bars=3,
            horizon=3,
            warmup=6,
            hidden_dim=8,
            epochs=8,
            seed=42,
            learning_rate="0.05",
            targets=list(nn.TARGETS),
        )

    def test_learning_reproducibility_and_unseen_validation(self):
        with localcontext() as ctx:
            ctx.prec = 4
            model = nn.train(self.x, **self.config)
        self.assertEqual(
            nn.model_digest(model),
            "c20ae45fbee065106009d379372f32f53f25fd6ba3785c85de1477063f43f13b",
        )
        self.assertEqual(
            nn.validate(
                decode(encode(model)),
                expected_sha256=digest(encode(model)),
                closes=self.x,
            ),
            model,
        )
        initial: dict = dict(self.config, epochs=1)
        first = nn.train(self.x, **initial)
        for layer in ("hidden", "output"):
            self.assertNotEqual(first["weights"][layer], model["weights"][layer])
        self.assertLess(
            Decimal(model["metrics"]["training_huber_loss"]),
            Decimal(first["metrics"]["training_huber_loss"]),
        )
        self.assertEqual(model["metrics"]["training_samples"], 40)
        self.assertEqual(model["metrics"]["validation_samples"], 18)
        changed = nn.train(
            self.x[:48] + [Decimal(400 - i) for i in range(24)], **self.config
        )
        for key in ("weights", "normalization"):
            self.assertEqual(model[key], changed[key])
        self.assertEqual(
            model["metrics"]["training_huber_loss"],
            changed["metrics"]["training_huber_loss"],
        )
        self.assertNotEqual(
            model["metrics"]["validation_huber_loss"],
            changed["metrics"]["validation_huber_loss"],
        )
        self.assertEqual(nn.predict(model, self.x), nn.predict(model, self.x[-6:]))
        self.assertEqual(set(nn.predict(model, self.x)), set(nn.TARGETS))

    def test_cpu_epoch_history_matches_worker_without_validation_feedback(self):
        for config in (self.config, dict(self.config, targets=["drawdown"], epochs=1)):
            data = nn.prepare(self.x, config)
            saved = deepcopy(data)
            weights, history = nn.fit_history(config, data)
            self.assertEqual(data, saved)
            self.assertEqual(
                weights, kernel.fit(data["x"], data["y"], nn._spec(config))
            )
            self.assertEqual(len(history), config["epochs"])
            for epoch, point in enumerate(history, 1):
                point_config: dict = dict(config, epochs=epoch)
                trained = nn.train(self.x, **point_config)["metrics"]
                self.assertEqual(
                    point,
                    dict(
                        epoch=epoch,
                        train_loss=trained["training_huber_loss"],
                        validation_loss=trained["validation_huber_loss"],
                    ),
                )
            other = nn.prepare(
                self.x[:51] + [Decimal(300 - i) for i in range(21)], config
            )
            alternate, second = nn.fit_history(config, other)
            self.assertEqual(alternate, weights)
            self.assertEqual(
                [p["train_loss"] for p in second], [p["train_loss"] for p in history]
            )
            self.assertNotEqual(second, history)

    def test_label_intervals_and_units(self):
        # t -> t+3: +20%, -25%, 0%. The realised loss is from the intermediate peak.
        x = self.x[:51] + [Decimal(v) for v in (100, 120, 90, 90)] + self.x[55:]
        prepared = nn.prepare(x, self.config)
        a, b, c = prepared["valid_y"][0]
        self.assertEqual((a, c), (-nn.UNIT // 10, nn.UNIT // 4))
        self.assertEqual(b, int(Decimal("0.1025").sqrt() * nn.UNIT))
        cfg: dict = dict(self.config, targets=["drawdown", "volatility"])
        self.assertEqual(nn.prepare(x, cfg)["valid_y"][0], [c, b])
        prediction = nn.predict(nn.train(x, **cfg), x)
        self.assertEqual(list(prediction), cfg["targets"])
        self.assertTrue(0 <= Decimal(prediction["drawdown"]) <= 1)
        self.assertGreaterEqual(Decimal(prediction["volatility"]), 0)

    def test_strict_inputs_and_untrusted_imports(self):
        for bad in (
            {"purge_bars": 2},
            {"warmup": 3},
            {"hidden_dim": 33},
            {"epochs": 257},
            {"targets": []},
            {"targets": ["drawdown", "drawdown"]},
            {"targets": ["bogus"]},
            {"learning_rate": 0.1},
            {"learning_rate": "0.0000001"},
            {"learning_rate": "1"},
            {"seed": True},
            {"train_bars": 30000, "hidden_dim": 32, "epochs": 256},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                config: dict = dict(self.config, **bad)
                nn.train(self.x, **config)
        for invalid in (
            1.0,
            Decimal("NaN"),
            Decimal("Infinity"),
            Decimal("0"),
            Decimal("-1"),
        ):
            with self.assertRaises(ValueError):
                nn.train([invalid, *self.x[1:]], **self.config)
        model = nn.train(self.x, **self.config)
        for changed in (
            dict(model, command="run"),
            dict(model, inputs=model["inputs"][::-1]),
            dict(model, seed=False),
            dict(model, weights={"hidden": [], "output": []}),
            dict(model, metrics=dict(model["metrics"], validation_huber_loss=0.1)),
        ):
            with self.assertRaises(ValueError):
                nn.validate(changed)
        modified = deepcopy(model)
        modified["weights"]["output"][0][0] += 1
        for proof in (
            dict(closes=self.x),
            dict(expected_sha256=nn.model_digest(model)),
        ):
            with self.assertRaises(ValueError):
                nn.validate(modified, **proof)
        with self.assertRaises(ValueError):
            nn.predict(model, self.x[:5])

    @unittest.skipUnless(util.find_spec("numpy"), "optional array arithmetic check")
    def test_vectorized_math_against_scalar_cpu(self):
        # Exercise broadcast axes, integer division signs, reductions and
        # multiple chunks on CPU. This does not produce any device receipt.
        np = import_module("numpy")

        class Array(np.ndarray):
            is_cuda = True

            def sum(self, dim):
                return super().sum(axis=dim)

            def clamp(self, low, high):
                return self.clip(low, high)

            def clamp_(self, low, high):
                self.clip(low, high, out=self)

            def sub_(self, other):
                self -= other
                return self

        arrays = SimpleNamespace(
            int64=np.int64,
            zeros_like=np.zeros_like,
            tensor=lambda v, dtype, device: np.asarray(v, dtype=dtype).view(Array),
            cat=lambda rows, dim: np.concatenate(rows, axis=dim).view(Array),
            cuda=SimpleNamespace(synchronize=lambda: None),
        )
        # 512 rows of both signs near the fixed-point bounds; include
        # partial chunks and compare every learned parameter.
        data = nn.prepare(self.x, self.config)
        x = data["x"] + [[sign * 4 * kernel.SCALE] * 5 for sign in (-1, 1)] * 256
        y = data["y"] + [[sign * 4 * kernel.SCALE] * 3 for sign in (-1, 1)] * 256
        spec = nn._spec(self.config)
        self.assertEqual(kernel.fit(x, y, spec), kernel.fit(x, y, spec, torch=arrays))

    def test_no_silent_gpu_fallback(self):
        data = nn.prepare(self.x, self.config)
        job: dict = dict(
            schema="neural-job.v1",
            input="a" * 64,
            attempt="b" * 64,
            engine="remote_gpu",
            x=data["x"],
            y=data["y"],
            trials=[nn._spec(self.config)],
        )
        with patch.object(kernel, "import_module") as get:
            get.return_value.cuda.is_available.return_value = False
            with self.assertRaises(ValueError):
                kernel.compute(encode(job))
        for extra in (
            dict(script="x"),
            dict(engine="auto"),
            dict(y=[]),
            dict(trials=[]),
            dict(trials=[dict(job["trials"][0], rate=10**9)]),
        ):
            with self.assertRaises(ValueError):
                kernel.compute(encode({**job, "engine": "remote_cpu", **extra}))


if __name__ == "__main__":
    unittest.main()
