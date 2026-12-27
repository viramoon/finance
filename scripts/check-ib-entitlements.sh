#!/usr/bin/env bash
set -euo pipefail

printf '%s\n' 'IBKR stock/OPRA sweep disabled by ADR-0298. Check authorized Databento EQUS and ThetaData Options Pro grants separately. Use finance-ib probe only for a permitted connection check.' >&2
exit 1
