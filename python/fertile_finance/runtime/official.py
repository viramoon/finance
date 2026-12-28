"""One authorized official feed per invocation. Credentials remain in this process."""

import argparse
from datetime import datetime, UTC
import json
from pathlib import Path
import re
from time import sleep, time_ns
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import build_opener, HTTPRedirectHandler, Request

from ..core.macro_event import FIELDS
from ..core.research_plan import digest, encode
from ..data_layer.backfill import Deferred, ProviderError, dispatch
from ..data_layer.history_storage import private
from ..data_layer.macro_archive import MacroArchive
from ..data_layer.macro_delivery import stage_events
from ..data_layer.macro_seed import document
from ..data_layer import official_sources as feeds


_URLS = {
    "bls-calendar": "https://www.bls.gov/schedule/news_release/bls.ics",
    "bea-calendar": "https://www.bea.gov/news/schedule/ics/online-calendar-subscription.ics",
    "fomc-calendar": "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm",
    "fomc": "https://www.federalreserve.gov/feeds/press_monetary.xml",
}
_LIMIT = 32 * 1024**2


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise ValueError("Unexpected official endpoint redirect")


def _fetch(request):
    try:
        with build_opener(_NoRedirect()).open(request, timeout=25) as response:
            data = response.read(_LIMIT + 1)
            if (
                response.status == 200
                and 0 < len(data) <= _LIMIT
                and int(response.headers.get("Content-Length", len(data))) == len(data)
            ):
                return data
    except HTTPError as exc:
        exc.close()
        raise ProviderError("Incomplete official response", exc.code) from None
    except Exception:
        pass
    raise ValueError("Incomplete official response")


def _acquire(source, config, get):
    if source in _URLS:
        raw = get(Request(_URLS[source]))
        if source == "fomc-calendar":
            return feeds.meeting_dates(raw, time_ns())
        if source == "fomc":
            return feeds.monetary(raw, time_ns())
        return feeds.calendar_events(raw, source, time_ns())
    year = datetime.now(UTC).year
    if source == "bls":
        ids = config["series"]
        years = config["years"]
        if not (
            isinstance(ids, list)
            and 1 <= len(ids) == len(set(ids)) <= len(feeds.LABOR)
            and all(k in feeds.LABOR for k in ids)
            and type(years) is int
            and 1 <= years <= 10
        ):
            raise ValueError("Unsupported BLS request")
        payload = dict(seriesid=ids, startyear=str(year - years + 1), endyear=str(year))
        if "key" in config:
            payload["registrationkey"] = config["key"]
        raw = get(
            Request(
                "https://api.bls.gov/publicAPI/v2/timeseries/data/",
                encode(payload),
                {"Content-Type": "application/json"},
            )
        )
        return feeds.bls(raw, ids, time_ns())
    if source == "bea":
        table, line = config["table"], config["line"]
        if (
            table not in ("T10101", "T10105", "T20100", "T20600", "T20304", "T20305")
            or not re.fullmatch("[0-9]{1,3}", line)
            or not config["key"]
        ):
            raise ValueError("Unsupported NIPA request")
        params = dict(
            UserID=config["key"],
            method="GetData",
            DatasetName="NIPA",
            TableName=table,
            Frequency="Q" if table.startswith("T1") else "M",
            Year=f"{year - 1},{year}",
            ResultFormat="JSON",
        )
        raw = get(Request("https://apps.bea.gov/api/data/?" + urlencode(params)))
        return feeds.bea(raw, table, line, time_ns())
    if source == "sec":
        cik = config["cik"]
        if (
            not re.fullmatch("[0-9]{10}", cik)
            or not int(cik)
            or "@" not in config["contact"]
        ):
            raise ValueError("SEC requires CIK and registered contact")
        headers = {"User-Agent": config["contact"]}
        reports = get(
            Request(f"https://data.sec.gov/submissions/CIK{cik}.json", headers=headers)
        )
        sleep(1)
        facts = get(
            Request(
                f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik}.json",
                headers=headers,
            )
        )
        return feeds.sec(facts, reports, cik, time_ns())
    if source in feeds.SURVEYS:
        path = config["path"]
        if not re.fullmatch(r"/[A-Za-z0-9_./-]{1,240}\.csv", path) or ".." in path:
            raise ValueError("Expected reviewed official CSV location")
        raw = get(Request("https://" + feeds.SURVEYS[source] + path))
        return feeds.survey(raw, source, config, time_ns())
    raise ValueError("Unknown official feed")


def _key(row):
    return (
        row["series"],
        row["measure"],
        row["period"],
        row["release_id"] if row["source"] in {"sec", *feeds.SURVEYS} else "",
    )


def _content(row):
    # Re-polling an unchanged current table must not invent a new vintage.
    data = {key: row[key] for key in FIELDS}
    data["details"] = {
        k: v
        for k, v in row["details"].items()
        if k not in ("captured_ns", "response_sha256", "previous_scheduled_ns")
    }
    if data["kind"] in {"value_changed", "schedule_moved"}:
        data.update(kind="capture", previous=None)
    if row["evidence"] == "captured":
        data.pop("available_ns")
        if row["source"] in ("bls", "bea"):
            data.pop("release_id")
    return digest(encode(data))


def collect(archive, alias, path, *, fetch=_fetch, stage_only=False):
    settings = private(path)
    config = document(settings)
    source = archive.source(alias)
    if (
        config.get("enabled") is not True
        or source != config["source"]
        or archive.license_id(alias) != config["license"]
        or source not in {*_URLS, *feeds.SURVEYS, "bea", "bls", "sec"}
    ):
        raise ValueError("Feed disabled or source mismatch")

    def confirm():
        if archive.source(alias) != source or private(path) != settings:
            raise ValueError("Authorization changed")

    hashes = []

    def get(request):
        confirm()
        if source in _URLS:  # Current publication calendar and announcement feed.
            raw = fetch(request)
        else:
            try:
                with dispatch(source):
                    raw = fetch(request)
            except Deferred as exc:
                exc.sent = bool(hashes)
                raise
        confirm()
        if not raw or len(raw) > _LIMIT:
            raise ValueError("Invalid official response size")
        hashes.append(digest(raw))
        return raw

    repo = archive._open(alias)
    if repo.pending.exists() or repo.retiring.exists():
        if stage_only:
            return {"status": "pending"}
        archive.resume(alias)
    fresh = _acquire(source, config, get)
    previous = {}
    if repo.active():
        for row in archive.read(alias, cutoff_ns=str(time_ns()), visibility="public"):
            key = _key(row)
            if key not in previous or int(row["available_ns"]) > int(
                previous[key]["available_ns"]
            ):
                previous[key] = row

    rows = []
    observed = {}
    for row in fresh:
        key = _key(row)
        content = _content(row)
        if key in observed:
            if observed[key] != content:
                raise ValueError("Conflicting observations within response")
            continue
        observed[key] = content
        prior = previous.get(key)
        if prior and _content(prior) == content:
            continue
        if prior and row["source"] in ("bls", "bea") and row["value"] is not None:
            row.update(kind="value_changed", previous=prior["value"])
        if (
            prior
            and row["kind"] != "withdrawn"
            and row["measure"] == "schedule"
            and row["details"]["scheduled_ns"] != prior["details"]["scheduled_ns"]
        ):
            row.update(kind="schedule_moved")
            row["details"]["previous_scheduled_ns"] = prior["details"]["scheduled_ns"]
        row["details"]["response_sha256"] = ",".join(hashes)
        rows.append(row)
    confirm()
    if not rows:
        return {"status": "unchanged", "rows": 0}
    result = stage_events(archive, alias, rows)
    if stage_only or result["status"] == "unchanged":
        return result
    confirm()
    return archive.publish(alias)


def main():
    parser = argparse.ArgumentParser(prog="finance-official", allow_abbrev=False)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--series", required=True)
    parser.add_argument("--settings", required=True, type=Path)
    parser.add_argument("--stage-only", action="store_true")
    args = parser.parse_args()
    try:
        result = collect(
            MacroArchive(args.config),
            args.series,
            args.settings,
            stage_only=args.stage_only,
        )
        print(
            json.dumps(
                {k: result[k] for k in ("status", "rows", "checkpoint") if k in result}
            )
        )
    except Deferred as exc:
        print(json.dumps({"status": "deferred", "sent": exc.sent}))
    except Exception:
        parser.exit(1, "finance-official: source unavailable or refused\n")
