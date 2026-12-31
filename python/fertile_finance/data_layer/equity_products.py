"""Native EQUS bars only. Historical lower bounds do not establish entitlement."""

from datetime import date

SUMMARY, MINI = "equs.summary", "equs.mini"
START = {SUMMARY: date(2018, 1, 1), MINI: date(2023, 3, 28)}
CHANNEL = {SUMMARY: "bars.1d", MINI: "bars.1m"}
