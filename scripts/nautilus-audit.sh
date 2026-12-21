#!/usr/bin/env bash
# Run at the finance root. No candidate branch, commit or dependency is written.
set -Eeuo pipefail
cd -- "$(dirname -- "$0")/.."
out=${1:?usage: scripts/nautilus-audit.sh /absolute/output}
[[ $out == /* && $out != "$PWD" && $out != "$PWD/"* ]] || exit 2
mkdir -p -- "$out"
python3 -B scripts/nautilus_upstream.py --output "$out"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
archive=cargo-audit-x86_64-unknown-linux-gnu-v0.23.0.tgz
curl -fsSL --retry 3 --max-time 180 "https://github.com/rustsec/rustsec/releases/download/cargo-audit/v0.23.0/$archive" -o "$work/$archive"
echo "b77993532b253fcbf550996d7716465ec3d734d4e74e7f87bfb65a19add0fb59  $work/$archive" | sha256sum --check -
tar -xzf "$work/$archive" --strip-components=1 -C "$work"
git clone --quiet https://github.com/RustSec/advisory-db.git "$work/db"
python3 -B scripts/nautilus_security.py --output "$out" --database "$work/db" --cargo-audit "$work/cargo-audit"
