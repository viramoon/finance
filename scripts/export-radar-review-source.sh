#!/bin/sh
# Holiday rules and settlement calendar. No market samples are read.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- crates/finance-api/src/radar/session.rs
