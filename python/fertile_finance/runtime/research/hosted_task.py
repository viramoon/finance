"""Fixed loader sent to the disposable VM. Never called by the controller."""

from hashlib import sha256
from importlib import import_module
from io import BytesIO
import json
from pathlib import Path
import subprocess
import sys
import time
from zipfile import ZIP_DEFLATED, ZipFile


def execute(manifest_digest, payload_digest, *, root=Path("/content")):
    raw = (root / "manifest.json").read_bytes()
    payload = (root / "payload.zip").read_bytes()
    if (
        sha256(raw).hexdigest() != manifest_digest
        or sha256(payload).hexdigest() != payload_digest
    ):
        raise ValueError("unverified task")
    task = json.loads(raw)
    # Only credentials already available on the disposable research account.
    # No production token, encrypted remote, environment or mount is forwarded.
    auth = import_module("google.auth")
    api = import_module("googleapiclient.discovery")
    media = import_module("googleapiclient.http")
    creds, _ = auth.default(scopes=["https://www.googleapis.com/auth/drive"])
    files = api.build("drive", "v3", credentials=creds, cache_discovery=False).files()

    def download(item, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as out:
            reader = media.MediaIoBaseDownload(
                out,
                files.get_media(fileId=item["id"], supportsAllDrives=True),
                chunksize=4 * 1024**2,
            )
            done = False
            while not done:
                _, done = reader.next_chunk()
                if out.tell() > item["size"]:
                    raise ValueError("oversized input")
        if (
            path.stat().st_size != item["size"]
            or sha256(path.read_bytes()).hexdigest() != item["sha256"]
        ):
            raise ValueError("unverified input")

    download(task["inputs"], root / "inputs.json")
    inputs = json.loads((root / "inputs.json").read_bytes())
    for item in inputs:
        path = Path(item["path"])
        if path.is_absolute() or ".." in path.parts or len(path.parts) != 3:
            raise ValueError("invalid input path")
        download(item, root / "data" / path)
    work = root / "study"
    work.mkdir()
    with ZipFile(BytesIO(payload)) as archive:
        archive.extractall(work)
    outputs = root / "outputs"
    outputs.mkdir()
    entry = task["colab"]["entrypoint"]
    left = task["deadline"] - int(time.time())
    if left <= 0:
        raise TimeoutError
    if entry.endswith(".py"):
        args = [sys.executable, str(work / entry), str(root / "manifest.json")]
    else:
        args = [
            sys.executable,
            "-m",
            "jupyter",
            "nbconvert",
            "--execute",
            "--to",
            "notebook",
            "--ExecutePreprocessor.timeout=" + str(left),
            "--output-dir=" + str(outputs),
            str(work / entry),
        ]
    subprocess.run(
        args,
        cwd=work,
        timeout=left,
        check=True,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def upload(path, name):
        return files.create(
            body={"name": name, "parents": [task["outbox"]]},
            media_body=media.MediaFileUpload(str(path), resumable=True),
            fields="id,size",
            supportsAllDrives=True,
        ).execute()

    key = task["manifest_sha256"]
    artifact = root / "results.zip"
    with ZipFile(artifact, "x", compression=ZIP_DEFLATED) as result:
        for path in sorted(outputs.rglob("*")):
            if path.is_symlink() or not path.resolve().is_relative_to(outputs):
                raise ValueError("invalid output path")
            if path.is_file():
                result.write(path, path.relative_to(outputs))
    obj = upload(artifact, "outputs-" + key + ".zip")
    receipt = dict(
        schema="colab-result.v1",
        manifest_sha256=key,
        claim_sha256=task["claim_sha256"],
        output_id=obj["id"],
        size=int(obj["size"]),
    )
    path = root / "result.json"
    path.write_text(json.dumps(receipt, sort_keys=True))
    upload(path, "result-" + key + ".json")
