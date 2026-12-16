"""Exercise actual bootstrap scripts against isolated, synthetic Colab and Drive doubles."""

import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import digest, encode
from fertile_finance.research_runner import execute, parser
from fertile_finance.runtime.research.machine import release
from fertile_finance.runtime.research.publish import prepare
from fertile_finance.runtime.research.storage import Drive, Local

ACCOUNT = "research@example.invalid"


class FakeColab:
    """The VM content API uses absolute paths. exec starts inside /content."""

    def __init__(self, root: Path):
        self.root = root
        self.sessions = {"unrelated": ("?", "T4")}
        self.allocations = 0
        self.stops = []
        self.uploads = []
        self.device = "CPU"
        self.failure = ""
        self.account = ACCOUNT
        self.commands = []

    def __call__(self, argv, timeout, *, env):
        assert argv[:2] == ["colab", "--config"]
        assert Path(argv[2]).name == "sessions.json"
        assert timeout > 0 and set(env) <= {"HOME", "PATH", "LANG", "LC_ALL"}
        action = argv[3]
        self.commands.append(action)
        if action == "version":
            return b"Version: 0.8.1\n"
        if action == "whoami":
            return f"Email:         {self.account}\n".encode()
        if action == "sessions":
            lines = ["[colab] Notice: Synthetic CLI banner", ""]
            lines.extend(
                f"[{name}] {endpoint} | Hardware: {device} | Shape: standard | Variant: DEFAULT"
                for endpoint, (name, device) in self.sessions.items()
            )
            if not self.sessions:
                lines.append("[colab] No active sessions found on server.")
            return "\n".join(lines).encode()
        if action == "usage":
            return f"Active assignments: {len(self.sessions)}\n".encode()
        assert argv[4] == "-s"
        name = argv[5]
        params = argv[6:]
        if action == "new":
            self.allocations += 1
            if self.failure == "ambiguous":
                raise RuntimeError("lost allocation response")
            self.vm = self.root / f"machine-{self.allocations}"
            (self.vm / "content").mkdir(parents=True)
            self.endpoint = f"endpoint-{self.allocations}"
            self.sessions[self.endpoint] = (name, self.device)
            if self.failure == "lost":
                raise RuntimeError("timeout after assignment")
        elif action == "stop":
            if self.failure == "stop":
                raise RuntimeError("stop failed")
            assert name in (self.sessions[self.endpoint][0], self.endpoint)
            self.stops.append(name)
            if self.failure == "orphan":
                self.sessions[self.endpoint] = ("?", self.device)
            else:
                del self.sessions[self.endpoint]
                shutil.rmtree(self.vm)
        elif action == "upload":
            assert params[1].startswith("/content/")
            self.uploads.append(Path(params[1]).name)
            target = self.vm / params[1].lstrip("/")
            shutil.copyfile(params[0], target)
            if self.failure == "corrupt-runner" and target.name == "runner.pyz":
                target.write_bytes(b"bad zip")
            if self.failure == "identity" and target.name == "plan.txt":
                self.account = "other@example.invalid"
        elif action == "download":
            assert params[0].startswith("/content/")
            shutil.copyfile(self.vm / params[0].lstrip("/"), params[1])
        elif action == "exec":
            assert params[0] == "--timeout" and params[2] == "-f"
            source = Path(params[3]).read_text()
            assert "timeout=remaining" in source and "example.invalid" not in source
            subprocess.run(
                [sys.executable, "-I", "-S", "-c", source],
                cwd=self.vm / "content",
                env={},
                check=True,
                timeout=timeout,
                capture_output=True,
            )
        else:
            raise AssertionError(action)
        return b""


class FakeDrive:
    def __init__(self):
        self.objects = {}
        self.copies = 0
        self.interrupt = ""
        self.duplicates = False
        self.arrival: bytes | None = None
        self.truncate = False

    def __call__(self, argv, timeout, *, env):
        assert argv[0] == "rclone" and "--drive-skip-shortcuts" in argv
        assert timeout > 0 and set(env) <= {"PATH", "HOME", "LANG", "LC_ALL"}
        folder = argv[argv.index("--drive-root-folder-id") + 1]
        if argv[1] == "lsjson":
            name = argv[argv.index("--include") + 1].removeprefix("/")
            if (folder, name) not in self.objects:
                return b"[]"
            data = self.objects[folder, name]
            entry = {
                "Path": name,
                "Size": len(data),
                "ID": digest(name.encode()),
                "IsDir": False,
            }
            return json.dumps([entry] * (2 if self.duplicates else 1)).encode()
        if argv[1] == "copyto":
            assert "--immutable" in argv
            _, name = argv[3].split(":", 1)
            if self.interrupt and name.endswith(self.interrupt):
                raise RuntimeError("simulated upload interruption")
            if self.arrival is not None:
                self.objects[folder, name] = self.arrival
            if "--ignore-existing" in argv and (folder, name) in self.objects:
                return b""
            assert (folder, name) not in self.objects
            self.objects[folder, name] = Path(argv[2]).read_bytes()
            return b""
        assert argv[1:3] == ["backend", "copyid"]
        assert argv[argv.index("--max-transfer") + 1].endswith("B")
        assert argv[argv.index("--cutoff-mode") + 1] == "HARD"
        (payload,) = [
            v
            for (parent, key), v in self.objects.items()
            if parent == folder and digest(key.encode()) == argv[4]
        ]
        self.copies += 1
        Path(argv[5]).write_bytes(payload[:-1] if self.truncate else payload)
        return b""


class ColabTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.local = Local(self.root / "controller")
        self.config = self.root / "research.conf"
        self.config.write_text(
            "[research-in]\ntype = drive\nroot_folder_id = input_folder\n"
            "[research-out]\ntype = drive\nroot_folder_id = output_folder\n"
        )
        self.config.chmod(0o600)
        self.drive = FakeDrive()
        self.colab = FakeColab(self.root)
        self.enterContext(
            patch("fertile_finance.runtime.research.storage.command", self.drive)
        )
        self.enterContext(
            patch("fertile_finance.runtime.research.machine.command", self.colab)
        )
        self.study = prepare(expires_at=int(time.time()) + 3600, lookbacks=(2, 5))
        self.key = self.study.plan.key
        publisher = Local(self.root / "publisher")
        self.study.publish(publisher)
        self.call("publish", root=publisher)

    def call(self, action, *, root=None) -> dict:
        local = root or self.local
        cmd = [
            action,
            "--root",
            str(local.root),
            "--plan",
            self.key,
            "--drive-config",
            str(self.config),
        ]
        if action == "run":
            cmd += ["--allow-colab", "--colab-account", ACCOUNT]
        with local.locked():
            outcome = execute(parser().parse_args(cmd), local)
            assert isinstance(outcome, dict)
            return outcome

    def output(self, item):
        return ("output_folder", f"run-{self.key}-{item}.json")

    def test_cold_worker_uses_reviewed_code_and_disjoint_inputs(self):
        self.assertFalse(list(self.local.root.glob("*")))
        self.assertEqual(self.call("inspect")["plan"], self.key)
        self.assertEqual(self.colab.allocations, 0)
        summary = self.call("run")
        self.assertEqual(len(summary["artifacts"]), 3)
        self.assertEqual(
            self.colab.uploads,
            [
                "runner.pyz",
                "plan.txt",
                "study.bin",
                "trial.txt",
                "trial.txt",
                "holdout.bin",
                "trial.txt",
            ],
        )
        self.assertEqual(self.colab.sessions, {"unrelated": ("?", "T4")})
        self.assertFalse(self.colab.vm.exists())
        self.assertIn(self.output("summary"), self.drive.objects)
        self.assertGreater(self.drive.copies, 10)
        self.assertEqual(self.call("run"), summary)
        self.assertEqual(self.call("verify")["trials"], 3)
        self.assertEqual(self.colab.allocations, 1)
        self.assertEqual(len(self.colab.stops), 1)
        with self.assertRaises(ValueError):
            self.call("run", root=Local(self.root / "different-controller"))

    def test_lost_upload_restarts_on_empty_vm_without_repeating_committed_trial(self):
        self.drive.interrupt = "2-result.json"
        with self.assertRaisesRegex(RuntimeError, "interruption"):
            self.call("run")
        self.assertEqual(self.colab.allocations, 1)
        self.assertFalse(self.colab.vm.exists())
        self.assertNotIn(self.output("2-done"), self.drive.objects)
        self.assertNotIn(self.output("summary"), self.drive.objects)
        self.assertNotIn("holdout.bin", self.colab.uploads)
        first = self.drive.objects[self.output("1-result")]
        self.drive.interrupt = ""
        self.assertEqual(self.call("status")["completed"], 1)
        self.assertEqual(self.call("run")["attempts"], 4)
        self.assertEqual(first, self.drive.objects[self.output("1-result")])
        self.assertEqual(self.colab.allocations, 2)
        self.assertEqual(self.colab.uploads.count("trial.txt"), 4)
        self.assertEqual(len(self.colab.stops), 2)

    def test_receipt_upload_failure_recovers_exact_local_intent(self):
        self.drive.interrupt = "1-done.json"
        with self.assertRaisesRegex(RuntimeError, "interruption"):
            self.call("run")
        self.assertIn(self.output("1-result"), self.drive.objects)
        self.assertNotIn(self.output("1-done"), self.drive.objects)
        with self.assertRaisesRegex(RuntimeError, "Pending upload"):
            self.call("status")
        self.drive.interrupt = ""
        self.assertEqual(self.call("run")["attempts"], 3)
        self.assertEqual(self.colab.uploads.count("trial.txt"), 3)

    def test_reject_rollback_or_forged_remote_entries_and_local_bypass(self):
        self.call("run")
        obj = self.output("1-done")
        previous = self.drive.objects.pop(obj)
        for action in ("status", "verify", "run"):
            with self.assertRaisesRegex(ValueError, "rolled back"):
                self.call(action)
        self.drive.objects[obj] = previous
        self.drive.objects[self.output("4-start")] = encode({"plan": self.key})
        with self.assertRaisesRegex(ValueError, "Unrecognized remote"):
            self.call("status")
        self.study.publish(self.local)
        args = parser().parse_args(
            ["status", "--plan", self.key, "--root", str(self.local.root)]
        )
        with self.assertRaisesRegex(ValueError, "Wrong journal"):
            execute(args, self.local)
        self.assertEqual(self.colab.allocations, 1)

    def test_preflight_aborts_before_allocation(self):
        self.drive.duplicates = True
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            self.call("run")
        self.drive.duplicates = False
        self.drive.truncate = True
        with self.assertRaisesRegex(ValueError, "Truncated"):
            self.call("run")
        self.drive.truncate = False
        missing = ("input_folder", f"part-{self.study.plan.holdout}.bin")
        self.drive.objects.pop(missing)
        with self.assertRaisesRegex(ValueError, "Missing"):
            self.call("run")
        self.assertEqual(self.colab.allocations, 0)

    def test_unknown_identity_and_wrong_hardware(self):
        self.colab.account = "unknown@example.invalid"
        with self.assertRaisesRegex(RuntimeError, "identity"):
            self.call("run")
        self.assertEqual(self.colab.allocations, 0)
        self.colab.account = ACCOUNT
        self.colab.device = "T4"
        with self.assertRaisesRegex(RuntimeError, "hardware"):
            self.call("run")
        self.assertEqual(len(self.colab.stops), 1)
        self.assertFalse(self.colab.uploads)

    def test_unverified_program_never_gets_data(self):
        self.colab.failure = "corrupt-runner"
        with self.assertRaises(subprocess.CalledProcessError):
            self.call("run")
        self.assertNotIn("study.bin", self.colab.uploads)
        self.assertEqual(len(self.colab.stops), 1)

    def test_stop_failure_prevents_completion_and_can_be_recovered(self):
        self.colab.failure = "stop"
        with self.assertRaisesRegex(RuntimeError, "stop failed"):
            self.call("run")
        self.assertNotIn(self.output("summary"), self.drive.objects)
        with self.assertRaisesRegex(RuntimeError, "Pending Colab"):
            self.call("run")
        self.colab.failure = "orphan"
        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            release(self.local)
        self.colab.failure = ""
        release(self.local)
        self.assertEqual(self.colab.stops[-1], "endpoint-1")
        self.assertEqual(self.call("run")["attempts"], 3)
        self.assertEqual(self.colab.allocations, 1)

    def test_lost_assignment_response_never_stops_an_unrelated_session(self):
        self.colab.failure = "lost"
        with self.assertRaisesRegex(RuntimeError, "timeout"):
            self.call("run")
        self.assertEqual(len(self.colab.stops), 1)
        self.assertEqual(self.colab.sessions, {"unrelated": ("?", "T4")})
        self.colab.failure = "ambiguous"
        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            self.call("run")
        with self.assertRaisesRegex(RuntimeError, "Pending Colab"):
            self.call("run")
        self.colab.sessions["late"] = ("?", "CPU")
        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            release(self.local, confirm_inactive=True)
        del self.colab.sessions["late"]
        release(self.local, confirm_inactive=True)
        self.assertIsNone(self.local.get("active.json"))
        self.assertEqual(len(self.colab.stops), 1)

    def test_invalid_drive_config_and_expiry_stop_transfers(self):
        self.config.chmod(0o644)
        with self.assertRaises(ValueError):
            Drive(self.local, self.config, "research-in")
        self.config.chmod(0o600)
        drive = Drive(self.local, self.config, "research-in")

        def revoked():
            raise PermissionError("revoked")

        drive.check = revoked
        with self.assertRaises(PermissionError):
            drive.get("payload.bin")
        with self.config.open("a") as file:
            file.write("token_url = https://example.invalid\n")
        with self.assertRaises(ValueError):
            Drive(self.local, self.config, "research-out")

    def test_validation_only_and_resume_final_without_opening_holdout_early(self):
        commands = [
            "run",
            "--root",
            str(self.local.root),
            "--plan",
            self.key,
            "--drive-config",
            str(self.config),
            "--allow-colab",
            "--colab-account",
            ACCOUNT,
            "--validation-only",
        ]
        with self.local.locked():
            first = execute(parser().parse_args(commands), self.local)
            self.assertEqual(execute(parser().parse_args(commands), self.local), first)
        self.assertIn(self.output("frozen"), self.drive.objects)
        self.assertIn(self.output("validation"), self.drive.objects)
        self.assertNotIn(self.output("summary"), self.drive.objects)
        self.assertNotIn("holdout.bin", self.colab.uploads)
        self.assertEqual(self.colab.allocations, 1)
        self.assertEqual(len(self.colab.stops), 1)
        self.assertEqual(self.call("run")["attempts"], 3)
        self.assertEqual(self.colab.allocations, 2)
        self.assertEqual(self.colab.uploads.count("holdout.bin"), 1)
        self.assertEqual(self.colab.uploads.count("trial.txt"), 3)

    def test_intervening_drive_object_is_never_replaced_or_trusted(self):
        drive = Drive(self.local, self.config, "research-out")
        self.drive.arrival = b"first"
        with self.assertRaisesRegex(ValueError, "Conflicting"):
            drive.put("race.bin", b"other")
        self.assertEqual(self.drive.objects["output_folder", "race.bin"], b"first")
        drive.put("race.bin", b"first")
