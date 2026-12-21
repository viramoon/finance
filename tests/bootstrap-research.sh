#!/usr/bin/env bash
# Exercise the pinned uv in a disposable prefix. Do not install system packages or LLVM.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
source toolchain.env
export REAL_UV
REAL_UV=$(command -v uv)
[[ $("$REAL_UV" --version) == "uv $UV_VERSION"* ]]
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export HOME="$work/home" FINANCE_RESEARCH_TOOLCHAIN_ROOT="$work/research"
export FINANCE_BUILD_ROOT="$work/build" UV_TEST_CALLS="$work/calls"
root="$FINANCE_RESEARCH_TOOLCHAIN_ROOT"
mkdir -p "$HOME" "$work/bin"
for program in apt-get sudo; do ln -s /bin/true "$work/bin/$program"; done
export PATH="$work/bin:$PATH"
bash scripts/bootstrap-research.sh --dry-run
[[ ! -e "$root" && ! -e "$FINANCE_BUILD_ROOT" ]]

llvm="$FINANCE_BUILD_ROOT/tools/llvm-$LLVM_VERSION/bin"
mkdir -p "$root/uv-$UV_VERSION" "$root/cargo/bin" "$llvm"
ln -s /bin/true "$root/cargo/bin/rustup"
printf '#!/bin/sh\necho "clang version %s"\n' "$LLVM_VERSION" > "$llvm/clang"
cat > "$root/uv-$UV_VERSION/uv" <<'SH'
#!/bin/sh
printf '%s\n' "$*" >> "$UV_TEST_CALLS"
if [ "${UV_TEST_FAIL:-}" = 1 ]; then exit 37; fi
exec "$REAL_UV" "$@"
SH
chmod +x "$root/uv-$UV_VERSION/uv" "$llvm/clang"
bash scripts/bootstrap-research.sh
[[ $(readlink "$root/bin/python3") == "$root/python/"* ]]
[[ $("$root/bin/python" --version) == "Python $PYTHON_VERSION" ]]
cp "$root/env.sh" "$work/expected"
"$root/bin/python3" -m venv --without-pip "$work/other"
# shellcheck source=/dev/null
source "$root/env.sh"
VIRTUAL_ENV="$work/other" UV_OFFLINE=1 bash scripts/bootstrap-research.sh
[[ $(readlink "$root/bin/python3") == "$root/python/"* ]]
[[ $(grep -c '^python install ' "$UV_TEST_CALLS") == 1 ]]
cmp "$work/expected" "$root/env.sh"
printf '# previous working configuration\n' >> "$root/env.sh"
cp "$root/env.sh" "$work/before-failure"
status=0
UV_TEST_FAIL=1 bash scripts/bootstrap-research.sh || status=$?
[[ $status == 37 ]]
cmp "$work/before-failure" "$root/env.sh"
echo 'PASS managed Python install, offline reuse and failure preservation'
