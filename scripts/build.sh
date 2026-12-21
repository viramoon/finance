#!/usr/bin/env bash
# 离线复用外部核准的 wheel，或从锁定上游构建。禁止从索引下载 Nautilus。
set -Eeuo pipefail
umask 027
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo"
if [[ -n "${FINANCE_TOOLCHAIN_ENV:-}" ]]; then
  source "$FINANCE_TOOLCHAIN_ENV"
elif [[ -f "${FERTILE_BOX_HOME:-/home/box}/fertile/env.sh" ]]; then
  source "${FERTILE_BOX_HOME:-/home/box}/fertile/env.sh"
fi
source "$repo/toolchain.env"
root=${FINANCE_BUILD_ROOT:-/home/box/fertile/cache/finance}
export FINANCE_BUILD_ROOT="$root"
fail() { echo "finance build: $*" >&2; exit 2; }
[[ $root == /* && $root != / ]] || fail "FINANCE_BUILD_ROOT 必须是绝对目录"
export BUILD_MODE=${BUILD_MODE-ci-pr}
case $BUILD_MODE in ci-pr|release) ;; *) fail 'BUILD_MODE 仅支持 ci-pr 或 release' ;; esac
[[ ${HIGH_PRECISION-true} == true ]] || fail '必须 HIGH_PRECISION=true'
export HIGH_PRECISION=true NAUTILUS_COMMIT PARALLEL_BUILD=false
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2} CARGO_INCREMENTAL=0
vendor="$repo/vendor/nautilus_trader"
[[ -f "$vendor/pyproject.toml" ]] || fail "先 git submodule update --init --recursive"
[[ $(git rev-parse HEAD:vendor/nautilus_trader) == "$NAUTILUS_COMMIT" &&
   $(git -C "$vendor" rev-parse HEAD) == "$NAUTILUS_COMMIT" ]] || fail 'Nautilus gitlink 与工具链不一致'
dirty=$(git -C "$vendor" status --porcelain --untracked-files=all)
[[ -z $dirty ]] || fail "禁止直接在 vendor 修改源码或遗留未提交文件"
unset RUSTUP_TOOLCHAIN
[[ $(rustc --version) == "rustc $RUST_VERSION "* ]] || fail "需要 Rust $RUST_VERSION"
[[ $(uv --version | cut -d' ' -f2) == "$UV_VERSION" ]] || fail "需要 uv $UV_VERSION"
[[ $(python3 --version) == "Python $PYTHON_VERSION" ]] || fail "需要 Python $PYTHON_VERSION"
mkdir -p "$root"/{wheels,logs,sources}
exec 8>"$root/build.lock"
flock -x 8
if ! command -v clang >/dev/null ||
   [[ $(clang --version) != *"clang version $LLVM_VERSION"* ]]; then
  bash "$repo/scripts/setup-llvm.sh"
  export PATH="$root/tools/llvm-$LLVM_VERSION/bin:$PATH"
  export LIBCLANG_PATH="$root/tools/llvm-$LLVM_VERSION/lib"
  export LD_LIBRARY_PATH="$LIBCLANG_PATH${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi
[[ $(clang --version) == *"clang version $LLVM_VERSION"* &&
   $(ld.lld --version) == *"$LLVM_VERSION"* ]] || fail "需要 clang 和 lld $LLVM_VERSION"
export UV_CACHE_DIR="$root/uv-cache" UV_PROJECT_ENVIRONMENT="$root/venv"
python="$root/venv/bin/python"
python_lib=$(python3 -I -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')
export LD_LIBRARY_PATH="$python_lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
identity() { python3 -I -B "$repo/scripts/nautilus_wheel.py" "$@"; }
key=$(identity key)
wheel_dir="$root/wheels/$key"
mkdir -p "$root/cargo-target"
echo "BUILD_ID=$key"
start=$SECONDS
uv sync --locked --python "$PYTHON_VERSION" --group build --no-install-package nautilus-trader
if [[ -v FINANCE_WHEEL_DIR || -v FINANCE_WHEEL_MANIFEST_SHA256 ]]; then
  [[ ${FINANCE_WHEEL_DIR:-} == /* && ${FINANCE_WHEEL_MANIFEST_SHA256:-} =~ ^[a-f0-9]{64}$ ]] ||
    fail '外部 Wheel 需要绝对目录和独立核准的 FINANCE_WHEEL_MANIFEST_SHA256'
  wheel_dir=$FINANCE_WHEEL_DIR
  echo "BUILD_CACHE_HIT=approved"
elif [[ -e $wheel_dir || -L $wheel_dir ]]; then
  echo "BUILD_CACHE_HIT=true"
else
  echo "BUILD_CACHE_HIT=false"
  work=$(mktemp -d "$root/sources/$key.XXXXXXXX")
  trap 'rm -rf -- "$work"' EXIT
  mkdir "$work/wheel"
  export CARGO_TARGET_DIR="$work/target"
  bash "$repo/scripts/native-build.sh" "$work/source" "$work/wheel" "$python" "$work/trace" \
    2>&1 | tee "$root/logs/build-$key.log"
  identity record "$work/wheel" "$work/trace" "$key"
  mv -T -- "$work/wheel" "$wheel_dir"
fi
wheel=$(identity verify "$wheel_dir" "$key")
uv pip install --python "$python" --no-deps --reinstall --no-index "$wheel"
"$python" -I -B "$repo/scripts/verify-source.py" "$wheel_dir/build.json"
echo "BUILD_SECONDS=$((SECONDS-start))"
echo "SOURCE_COMMIT=$NAUTILUS_COMMIT"
echo "WHEEL_DIR=$wheel_dir"
echo "WHEEL_MANIFEST_SHA256=$(sha256sum "$wheel_dir/build.json" | cut -d' ' -f1)"
echo "FINANCE_PYTHON=$python"
