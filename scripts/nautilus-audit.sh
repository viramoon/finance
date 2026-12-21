#!/usr/bin/env bash
# Run at the finance root. No candidate branch, commit or dependency is written.
set -Eeuo pipefail
cd -- "$(dirname -- "$0")/.."
out=${1:?usage: scripts/nautilus-audit.sh /absolute/output}
[[ $out == /* && $out != "$PWD" && $out != "$PWD/"* ]] || exit 2
mkdir -p -- "$out"
if [[ -n $(find "$out" -mindepth 1 -maxdepth 1 -print -quit) ]]; then
  echo "use a new empty directory for each assessment" >&2
  exit 2
fi
python3 -B scripts/nautilus_upstream.py --output "$out"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
archive=cargo-audit-x86_64-unknown-linux-gnu-v0.23.0.tgz
curl -fsSL --retry 3 --max-time 180 "https://github.com/rustsec/rustsec/releases/download/cargo-audit/v0.23.0/$archive" -o "$work/$archive"
echo "b77993532b253fcbf550996d7716465ec3d734d4e74e7f87bfb65a19add0fb59  $work/$archive" | sha256sum --check -
tar -xzf "$work/$archive" --strip-components=1 -C "$work"
git clone --quiet https://github.com/RustSec/advisory-db.git "$work/db"
# cargo-audit checks yanks against the local sparse index. A clean runner
# has none, and a reused index may predate a withdrawal. Fetch both locked
# graphs in a disposable Cargo home without executing build scripts.
export CARGO_HOME="$work/cargo"
for manifest in vendor/nautilus_trader/Cargo.toml Cargo.toml; do
  cargo fetch --locked --manifest-path "$manifest" --target x86_64-unknown-linux-gnu
done
python3 -B scripts/nautilus_security.py --output "$out" --database "$work/db" --cargo-audit "$work/cargo-audit"
