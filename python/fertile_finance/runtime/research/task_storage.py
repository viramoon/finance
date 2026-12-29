"""One-way task inbox, plaintext partition store and immutable outbox."""

from collections import Counter
from configparser import ConfigParser
from copy import copy
import json
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

from ...core.market_policy import FUTURES
from ...data_layer.history_archive import History
from ...data_layer.history_storage import Drive as Crypt, private
from ...data_layer.research_pool import Object
from .storage import Drive, Local, _name

MANIFEST = re.compile(r"manifest-([0-9a-f]{64})\.json")
_NUMERIC = "|".join(re.escape(r) + "-" for r in FUTURES if r[0].isdigit())
PART = re.compile(
    r"(?:ibkr\.underlying|thetadata\.options|databento\.equs\.(?:summary|mini))\.1[md]/(?:[A-Z]|"
    + _NUMERIC
    + r")[A-Z0-9.-]{0,23}/[0-9]{4}-[0-9]{2}-[0-9]{2}\.parquet(?:\.json)?"
)
ID = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_-]{9,159}")


class TaskDrive(Drive):
    def __init__(self, local: Local, config: Path, role: str):
        super().__init__(local, config, role, task_mode=True)

    def manifests(self):
        if self.remote != "research-in:":
            raise ValueError("invalid input role")
        entries = json.loads(
            self._call(
                "lsjson", self.remote, "--files-only", "--include", "/manifest-*.json"
            )
        )
        if not isinstance(entries, list):
            raise ValueError("invalid input listing")
        counts = Counter(
            row["Path"] for row in entries if MANIFEST.fullmatch(row["Path"])
        )
        # An ambiguous name cannot block unrelated manifests. get() repeats
        # the uniqueness and ID check even for a previously seen filename.
        return sorted(name for name, count in counts.items() if count == 1)

    def _child(self, name: str, directory: bool):
        # rclone treats a pattern without the trailing slash as file-only.
        # Include both kinds to reject same-named files and directories.
        entries = json.loads(
            self._call(
                "lsjson",
                self.remote,
                "--include",
                "/" + name + "/",
                "--include",
                "/" + name,
            )
        )
        if entries == []:
            return None
        if not isinstance(entries, list) or len(entries) != 1:
            raise ValueError("ambiguous Drive path component")
        item = entries[0]
        if (
            item["Path"] != name
            or item["IsDir"] is not directory
            or not ID.fullmatch(item["ID"])
        ):
            raise ValueError("invalid Drive path component")
        return item

    def _parent(self, name: str, *, create=False):
        if self.remote != "research-data:":
            return self, _name(name)
        if not PART.fullmatch(name) or ".." in name:
            raise ValueError("invalid pool object")
        series, symbol, leaf = name.split("/")
        parent = copy(self)
        for folder in (series, symbol):
            child = parent._child(folder, True)
            if create and child is None:
                parent._call("mkdir", parent.remote + folder)
                child = parent._child(folder, True)
                if child is None:
                    raise RuntimeError("unconfirmed pool directory")
            if child is None:
                return None, leaf
            parent.folder_id = child["ID"]
        return parent, leaf

    def fetch_file(self, name: str, limit: int) -> Object | None:
        parent, leaf = self._parent(name)
        if parent is None:
            return None
        item = parent._child(leaf, False)
        if item is None:
            return None
        if type(item["Size"]) is not int or not 0 <= item["Size"] <= limit:
            raise ValueError("invalid Drive file length")
        return Object(item["ID"], parent._download(item, limit))

    def store_file(self, name: str, data: bytes) -> Object:
        if self.remote == "research-in:":
            raise PermissionError("read-only research inbox")
        parent, leaf = self._parent(name, create=True)
        if parent is None:
            raise RuntimeError("missing Drive parent")
        if parent._child(leaf, False) is None:
            with NamedTemporaryFile(dir=self.root) as file:
                file.write(data)
                file.flush()
                parent._call(
                    "copyto",
                    file.name,
                    parent.remote + leaf,
                    "--ignore-existing",
                    "--immutable",
                )
        obj = self.fetch_file(name, len(data))
        if obj is None or obj.data != data:
            raise ValueError("Drive readback conflict")
        return obj

    def verify_output(self, key, obj):
        row = self._child("outputs-" + key + ".zip", False)
        if not row or row["ID"] != obj["output_id"] or row["Size"] != obj["size"]:
            raise ValueError("unconfirmed research output")

    def _create(self, name, data):
        if self.remote != "research-out:":
            raise PermissionError("use the dedicated outbox")
        super()._create(name, data)


def folders(local: Local, config: Path, history: History):
    remotes = tuple(
        TaskDrive(local, config, name)
        for name in ("research-in", "research-data", "research-out")
    )
    # History validated both crypt definitions. Deployment requires those
    # actual encrypted remotes even though tests can mount synthetic replicas.
    config_paths = {
        volume.config for volume in history.volumes if isinstance(volume, Crypt)
    }
    if len(config_paths) != 1 or not all(isinstance(v, Crypt) for v in history.volumes):
        raise ValueError("Drive requires encrypted History replicas")
    parser = ConfigParser(interpolation=None)
    parser.read_string(private(next(iter(config_paths))).decode())
    roots = {
        parser[name]["root_folder_id"]
        for name in ("history-drive", "history-backup-drive")
    }
    roots.update(remote.folder_id for remote in remotes)
    if len(roots) != 5:
        raise ValueError("use disjoint Drive roots")
    return remotes
