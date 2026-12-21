#!/usr/bin/env bash
# Executed inside a disposable Debian 12 build container. No source write access.
set -Eeuo pipefail
umask 027
cd -- "$(dirname -- "$0")/.."
case "${BUILD_MODE:-}" in ci-pr|release) ;; *) exit 2 ;; esac
if [[ $EUID -eq 0 ]]; then
  uid=$(stat -c %u .)
  (( uid > 0 )) || { echo "A non-root checkout owner is required" >&2; exit 2; }
  export DEBIAN_FRONTEND=noninteractive
  apt-get -o Acquire::Retries=5 -o APT::Update::Error-Mode=any update
  apt-get -o Acquire::Retries=5 install -y --no-install-recommends \
    build-essential bison flex pkg-config libssl-dev zlib1g-dev libtinfo6 libxml2 libz3-4 \
    ca-certificates curl git tar gzip xz-utils time
  useradd --uid "$uid" --create-home --home-dir /build builder
  exec runuser -u builder -- bash scripts/nautilus-wheel-ci.sh
fi
export FINANCE_RESEARCH_TOOLCHAIN_ROOT="$HOME/tools" FINANCE_BUILD_ROOT="$HOME/build"
export HIGH_PRECISION=true CARGO_BUILD_JOBS=2
unset FINANCE_WHEEL_DIR FINANCE_WHEEL_MANIFEST_SHA256
bash scripts/bootstrap-research.sh
source "$FINANCE_RESEARCH_TOOLCHAIN_ROOT/env.sh"
mkdir /output/wheel /output/evidence
for stage in cold warm; do
  /usr/bin/time -f '{"seconds":%e,"peak_process_kib":%M,"user_seconds":%U,"system_seconds":%S}' \
    -o "/output/evidence/$stage.json" bash scripts/build.sh | tee "$HOME/$stage.log"
done
grep -qx BUILD_CACHE_HIT=false "$HOME/cold.log"
grep -qx BUILD_CACHE_HIT=true "$HOME/warm.log"
wheel_dir=$(sed -n 's/^WHEEL_DIR=//p' "$HOME/warm.log")
test "$wheel_dir" = "$(sed -n 's/^WHEEL_DIR=//p' "$HOME/cold.log")"
python="$FINANCE_BUILD_ROOT/venv/bin/python"
"$python" -I -B scripts/nautilus_acceptance.py run --manifest "$wheel_dir/build.json" \
  --output /output/evidence/result.json
cp "$wheel_dir"/*.whl "$wheel_dir"/{SHA256SUMS,build.json,source-commit} /output/wheel/
(cd /output/wheel && sha256sum --check SHA256SUMS && sha256sum build.json)
df -h /output
