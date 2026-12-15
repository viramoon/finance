"""Check the configured data root before invoking the WAL helper or publishing."""

from contextlib import chdir, redirect_stderr
from io import StringIO
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.data_layer import market_projector


class ProjectorRootTests(unittest.TestCase):
    def run_once(self, root, products):
        argv = ["finance-projector", "--once", "--data-root", str(root)]
        with (
            patch.object(sys, "argv", argv),
            patch.object(market_projector.signal, "signal"),
            patch.object(
                market_projector.WalCommand,
                "products",
                autospec=True,
                return_value=products,
            ) as discover,
            patch.object(market_projector.WalCommand, "read_after", return_value=[]),
            redirect_stderr(StringIO()) as errors,
        ):
            status = market_projector.main()
        return status, discover, errors.getvalue()

    def test_rejects_root_and_parent_links_before_discovery_or_publication(self):
        with TemporaryDirectory() as directory, chdir(directory):
            parent = Path(directory) / "real"
            data = parent / "data"
            data.mkdir(parents=True)
            Path("parent").symlink_to(parent, target_is_directory=True)
            Path("alias").symlink_to(data, target_is_directory=True)
            Path("dangling").symlink_to("absent", target_is_directory=True)
            Path("worktree/.git").mkdir(parents=True)
            Path("worktree/.git/HEAD").touch()
            before = set(Path(directory).rglob("*"))
            for root in (
                Path("alias"),
                Path("parent/data"),
                Path("dangling"),
                Path("parent/missing"),
                Path("parent/../real/data"),
                Path("real/../real/data"),
                Path("worktree"),
                Path("worktree/missing"),
            ):
                for spelling in (root, root.absolute()):
                    with self.subTest(root=spelling):
                        status, discover, errors = self.run_once(
                            spelling, [("fixture", "quotes")]
                        )
                        self.assertEqual(status, 1)
                        self.assertIn("finance-projector", errors)
                        discover.assert_not_called()
                        self.assertEqual(set(Path(directory).rglob("*")), before)

    def test_allows_real_absolute_and_relative_roots_and_empty_discovery(self):
        with TemporaryDirectory() as directory, chdir(directory):
            for root in (Path("relative"), Path(directory) / "absolute"):
                with self.subTest(root=root):
                    root.mkdir()
                    status, discover, errors = self.run_once(
                        root, [("fixture", "quotes")]
                    )
                    self.assertEqual(status, 0, errors)
                    self.assertEqual(
                        discover.call_args.args[0].command[-1], str(root.absolute())
                    )
                    self.assertTrue(
                        (
                            root
                            / "finance-state/market-projection/fixture/quotes/projection.sqlite3"
                        ).is_file()
                    )
            empty = Path("missing")
            status, discover, errors = self.run_once(empty, [])
            self.assertEqual(status, 0, errors)
            discover.assert_called_once()
            self.assertFalse(empty.exists())
