#!/usr/bin/env bash
# Build upstream's unmodified PEP 517 project in a fresh tree. No checkout is writable.
set -Eeuo pipefail
source_dir=$1
output=$2
python=$3
trace=$4
mkdir -p "$source_dir" "$trace"
git -C vendor/nautilus_trader archive "$NAUTILUS_COMMIT" | tar -x -C "$source_dir"
cmp vendor/nautilus_trader/Cargo.lock "$source_dir/Cargo.lock"

# build.py omits --locked. Keep the upstream features, profiles and compiler
# settings intact, adding only the lock guard and recording actual invocations.
export FINANCE_CARGO FINANCE_CLANG FINANCE_TRACE="$trace"
FINANCE_CARGO=$(command -v cargo)
FINANCE_CLANG=$(command -v clang)
cat > "$trace/cargo" <<'CARGO'
#!/usr/bin/env bash
set -eu
if [[ $1 == build ]]; then
  printf '%s\n' "cargo $* --locked" | tee "$FINANCE_TRACE/cargo.txt"
  exec "$FINANCE_CARGO" "$@" --locked
fi
exec "$FINANCE_CARGO" "$@"
CARGO
cat > "$trace/rustc-trace" <<'RUST'
#!/usr/bin/env bash
set -eu
if [[ ${2:-} == --crate-name && ${3:-} == nautilus_pyo3 ]]; then
  printf '%s\n' "${@:2}" > "$FINANCE_TRACE/rustc.txt"
fi
exec "$@"
RUST
cat > "$trace/clang" <<'CLANG'
#!/usr/bin/env bash
set -eu
case " $* " in
  *"/model/objects.c "*) printf '%s\n' "$@" > "$FINANCE_TRACE/clang.txt" ;;
  *"/model/objects.o "*) printf '%s\n' "$@" > "$FINANCE_TRACE/link.txt" ;;
esac
exec "$FINANCE_CLANG" "$@"
CLANG
chmod +x "$trace"/{cargo,rustc-trace,clang}
export PATH="$trace:$PATH" RUSTC_WRAPPER="$trace/rustc-trace"
export PYO3_PYTHON="$python" PYTHONUNBUFFERED=1
uv build --python "$python" --no-build-isolation --wheel --out-dir "$output" "$source_dir"
cmp vendor/nautilus_trader/Cargo.lock "$source_dir/Cargo.lock"
