"""Independent local witnesses for pinned metadata. No real Drive configuration."""

from pathlib import Path
from copy import deepcopy
from tempfile import TemporaryDirectory
from time import time_ns
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import digest, encode
from fertile_finance.runtime.research.coverage_exchange import transfer
from fertile_finance.runtime.research.storage import Local
from test_research_coverage import approval, manifest, MINUTE


class Metadata(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.sender, self.inbox, self.reader = (
            Local(root / name) for name in ("sender", "metadata", "receiver")
        )
        self.body = manifest()
        self.next: dict = dict(
            self.body, previous=digest(encode(self.body)), revision=2
        )
        self.next["series"] = [dict(self.body["series"][0], receipts=[])]

    def request(self, body: dict, action: str, **scope) -> dict:
        grant = approval(
            body,
            scope.pop("scope", "cross_device"),
            **dict({"cross_device": True}, **scope),
        )
        permit: dict = dict(
            schema="fertile.finance/coverage-transfer/v1",
            input=digest(str(self.inbox.root).encode()),
            action=action,
            tracker="b" * 64,
            metadata_only=True,
            approval_sha256=digest(encode(grant)),
            expires_ns=str(time_ns() + MINUTE),
            revision=body["revision"],
            previous=body["previous"],
        )
        return dict(
            permit=permit,
            approval=grant,
            manifest=body if action == "publish" else None,
        )

    def test_transfer_and_pull_explicit_one_step_chain(self):
        send, receive = self.sender, self.reader
        for body in (self.body, self.next):
            for _ in range(2):
                transfer(self.inbox, send, **self.request(body, "publish"))
                transfer(self.inbox, receive, **self.request(body, "pull"))
            data = encode(body)
            self.assertEqual(receive.require(f"coverage-{digest(data)}.json"), data)
        remote = sorted(self.inbox.root.glob("*.json"))
        self.assertEqual(len(remote), 4)
        for f in remote:
            self.assertEqual(f.read_bytes(), receive.require(f.name))
            self.assertNotIn(b"expires_ns", f.read_bytes())
            self.assertNotIn(b"cross_device", f.read_bytes())

    def test_transfer_rejects_changed_partition_after_omission(self):
        for body in (self.body, self.next):
            transfer(self.inbox, self.sender, **self.request(body, "publish"))
            transfer(self.inbox, self.reader, **self.request(body, "pull"))
        third = deepcopy(self.body)
        third.update(revision=3, previous=digest(encode(self.next)))
        changed = deepcopy(third)
        changed["series"][0]["receipts"][0]["sha256"] = "b" * 64
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.sender, **self.request(changed, "publish"))
        self.assertEqual(len(list(self.inbox.root.glob("*.json"))), 4)
        transfer(self.inbox, self.sender, **self.request(third, "publish"))
        transfer(self.inbox, self.reader, **self.request(third, "pull"))
        (self.reader.root / f"coverage-{digest(encode(self.body))}.json").unlink()
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.reader, **self.request(third, "pull"))

    def test_no_remote_access_on_permission_error(self):
        with patch.object(self.inbox, "get") as read:
            for field, value in (
                ("action", "pull"),
                ("input", "unreviewed"),
                ("expires_ns", "1"),
                ("metadata_only", False),
                ("approval_sha256", "0" * 64),
                ("unknown", True),
            ):
                request = self.request(self.body, "publish")
                request["permit"][field] = value
                with self.assertRaises(PermissionError):
                    transfer(self.inbox, self.sender, **request)
            for use in (
                self.request(self.body, "pull", cross_device=False),
                self.request(self.body, "pull", scope="local"),
                self.request(self.body, "pull", scope="hosted", hosted=True),
                self.request(self.body, "pull", record_local=False),
                self.request(self.body, "pull", derive_non_display=False),
                self.request(self.body, "pull", expires_ns="1"),
            ):
                with self.assertRaises(PermissionError):
                    transfer(self.inbox, self.reader, **use)
            read.assert_not_called()

    def test_parent_required_conflict_or_vanished_payload_stops(self):
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.sender, **self.request(self.next, "publish"))
        transfer(self.inbox, self.sender, **self.request(self.body, "publish"))
        transfer(self.inbox, self.sender, **self.request(self.next, "publish"))
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.reader, **self.request(self.next, "pull"))
        different = dict(self.body, series=self.next["series"])
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.sender, **self.request(different, "publish"))
        missing = self.inbox.root / f"coverage-{digest(encode(self.body))}.json"
        missing.unlink()
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.reader, **self.request(self.body, "pull"))
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.sender, **self.request(self.body, "publish"))
        self.assertFalse(missing.exists())

    def test_reject_unreviewed_extra_fields_and_unknown_series_before_upload(self):
        for body in (
            dict(self.body, raw=True),
            dict(self.body, series=[]),
            dict(
                self.body,
                series=[dict(self.body["series"][0], version="v2", receipts=[])],
            ),
        ):
            with self.assertRaises((PermissionError, ValueError)):
                transfer(self.inbox, self.sender, **self.request(body, "publish"))
        self.assertEqual(list(self.inbox.root.iterdir()), [])

    def test_lost_commit_reply_safe_retry_and_no_partially_visible_transfer(self):
        create = self.inbox._create

        def fail_marker(name, data):
            if name.startswith("coverage-ref-"):
                raise ConnectionError
            create(name, data)

        publish = self.request(self.body, "publish")
        pull = self.request(self.body, "pull")
        with patch.object(self.inbox, "_create", side_effect=fail_marker):
            with self.assertRaises(ConnectionError):
                transfer(self.inbox, self.sender, **publish)
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.reader, **pull)
        self.assertEqual(len(list(self.inbox.root.glob("*.json"))), 1)
        transfer(self.inbox, self.sender, **publish)
        transfer(self.inbox, self.reader, **pull)
        self.assertEqual(len(list(self.inbox.root.glob("*.json"))), 2)
        ref = next(self.inbox.root.glob("coverage-ref-*.json"))
        ref.write_bytes(b"{}")
        with self.assertRaises(ValueError):
            transfer(self.inbox, self.reader, **pull)

    def test_revocation_between_payload_and_commit(self):
        def current():
            if list(self.inbox.root.glob("coverage-*.json")):
                raise PermissionError("revoked")

        with self.assertRaises(PermissionError):
            transfer(
                self.inbox,
                self.sender,
                current=current,
                **self.request(self.body, "publish"),
            )
        self.assertEqual(len(list(self.inbox.root.glob("coverage-*.json"))), 1)
        self.assertFalse(list(self.inbox.root.glob("coverage-ref-*.json")))
        self.assertFalse(list(self.sender.root.glob("coverage-ref-*.json")))

    def test_cli_has_separate_local_review_and_metadata_only_ack(self):
        from io import StringIO
        import json
        from fertile_finance.runtime.research import coverage

        for action, state in (("publish", self.sender), ("pull", self.reader)):
            request = self.request(self.body, action)
            argv = [
                "coverage",
                action,
                "--state",
                str(state.root),
                "--drive-config",
                "fixture",
            ]
            for k, v in request.items():
                if v is None:
                    continue
                path = state.root / k
                path.write_bytes(encode(v))
                path.chmod(0o600)
                argv.extend(["--" + k, str(path)])
            with (
                patch("sys.argv", argv),
                patch("sys.stdout", new_callable=StringIO) as log,
                patch(
                    "fertile_finance.runtime.research.storage.Drive",
                    return_value=self.inbox,
                ),
            ):
                self.assertEqual(coverage.main(), 0)
                self.assertEqual(
                    json.loads(log.getvalue()), dict(status="metadata_verified")
                )
