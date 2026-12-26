"""Strict, offline decoders for authorized official macro and filing responses."""

from calendar import month_name, timegm
import csv
from datetime import datetime, UTC
from decimal import Decimal
from email.utils import parsedate_to_datetime
from hashlib import sha256
from html.parser import HTMLParser
from io import StringIO
import json
import re
from urllib.parse import urlsplit
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

from ..core.macro_event import check_event, decimal_value, instant, SECOND
from .macro_seed import document

LABOR = {
    "CUSR0000SA0": ("consumer_prices", "index", "seasonally_adjusted"),
    "CUUR0000SA0": ("consumer_prices", "index", "not_adjusted"),
    "CES0000000001": ("nonfarm_payrolls", "thousands", "seasonally_adjusted"),
    "LNS14000000": ("unemployment_rate", "percent", "seasonally_adjusted"),
}
SURVEYS = {
    "spf": "www.philadelphiafed.org",
    "nyfed": "www.newyorkfed.org",
    "cleveland": "www.clevelandfed.org",
}


def _row(
    source,
    series,
    measure,
    period,
    release,
    captured,
    value=None,
    unit="event",
    *,
    kind="capture",
    evidence="captured",
    when=None,
    **details,
):
    if value is not None:
        decimal_value(value)
    result = dict(
        schema="macro.v1",
        source=source,
        series=series,
        measure=measure,
        period=period,
        release_id=release,
        kind=kind,
        evidence=evidence,
        available_ns=str(captured if when is None else when),
        value=value,
        previous=None,
        unit=unit,
        details={"captured_ns": str(captured), **details},
    )
    check_event(result)
    return result


def bls(raw, requested, captured):
    payload = document(raw)
    if payload["status"] != "REQUEST_SUCCEEDED" or payload.get("message"):
        raise ValueError("Incomplete BLS response")
    pending = set(requested)
    output = []
    for group in payload["Results"]["series"]:
        key = group["seriesID"]
        if key not in pending or not group["data"]:
            raise ValueError("BLS series coverage mismatch")
        pending.remove(key)
        measure, unit, adjustment = LABOR[key]
        for item in group["data"]:
            if item["period"] == "M13":
                continue
            if not re.fullmatch("M(0[1-9]|1[0-2])", item["period"]) or not re.fullmatch(
                "[0-9]{4}", item["year"]
            ):
                raise ValueError("Invalid labor observation")
            month = item["year"] + "-" + item["period"][1:]
            value = item["value"]
            missing = value in ("-", ".", "N/A")
            output.append(
                _row(
                    "bls",
                    key,
                    measure,
                    month,
                    "bls-" + str(captured),
                    captured,
                    None if missing else value,
                    unit,
                    kind="omitted" if missing else "capture",
                    seasonal=adjustment,
                    original=value,
                )
            )
    if pending or not output:
        raise ValueError("Missing labor series")
    return output


def bea(raw, table, line, captured):
    result = document(raw)["BEAAPI"]["Results"]
    if "Error" in result or result.get("NextLink"):
        raise ValueError("Incomplete BEA result")
    output = []
    for entry in result["Data"]:
        if str(entry["LineNumber"]) != line:
            continue
        period = entry["TimePeriod"]
        if not re.fullmatch(r"[0-9]{4}(M(0[1-9]|1[0-2])|Q[1-4])", period):
            raise ValueError("Unknown observation period")
        raw_value = entry["DataValue"].strip()
        missing = raw_value in ("---", "...", "(NA)", "(D)")
        if not missing and not re.fullmatch(
            r"[+-]?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?", raw_value
        ):
            raise ValueError("Unknown BEA precision")
        output.append(
            _row(
                "bea",
                entry["SeriesCode"],
                table + "-" + line,
                period.replace("M", "-"),
                "bea-" + str(captured),
                captured,
                None if missing else raw_value.replace(",", ""),
                entry["METRIC_NAME"],
                kind="omitted" if missing else "capture",
                unit_mult=str(entry["UNIT_MULT"]),
                original=raw_value,
                description=entry.get("LineDescription", ""),
            )
        )
    if not output:
        raise ValueError("Requested BEA line missing")
    return output


def sec(facts, submissions, cik, captured):
    def unique(pairs):
        values = dict(pairs)
        if len(values) != len(pairs):
            raise ValueError("Ambiguous filing property")
        return values

    company = json.loads(
        facts, parse_float=Decimal, parse_constant=Decimal, object_pairs_hook=unique
    )
    index = document(submissions)
    if any(str(group["cik"]).zfill(10) != cik for group in (company, index)):
        raise ValueError("Filing issuer mismatch")
    recent = index["filings"]["recent"]
    times = dict(
        zip(recent["accessionNumber"], recent["acceptanceDateTime"], strict=True)
    )
    if len(times) != len(recent["accessionNumber"]):
        raise ValueError("Duplicate accession")
    output = []
    for tag in ("EarningsPerShareBasic", "EarningsPerShareDiluted"):
        if tag not in company["facts"]["us-gaap"]:
            continue
        for row in company["facts"]["us-gaap"][tag]["units"]["USD/shares"]:
            accession = row["accn"]
            if accession not in times or row["form"] not in (
                "10-K",
                "10-Q",
                "10-K/A",
                "10-Q/A",
            ):
                continue
            stamp = instant(times[accession])
            if stamp > captured or type(row["val"]) not in (int, Decimal):
                raise ValueError("Invalid accepted filing")
            number = Decimal(row["val"])
            if (
                not number.is_finite()
                or not -40 <= number.adjusted() < 40
                or len(number.as_tuple().digits) > 80
            ):
                raise ValueError("Invalid EPS precision")
            output.append(
                _row(
                    "sec",
                    cik,
                    tag,
                    row["start"] + "/" + row["end"],
                    accession,
                    captured,
                    format(number, "f"),
                    "USD/shares",
                    when=stamp,
                    evidence="accepted",
                    kind="restatement" if row["form"].endswith("/A") else "capture",
                    category="earnings",
                    cik=cik,
                    accepted_at=times[accession],
                    tag=tag,
                    taxonomy="us-gaap",
                    form=row["form"],
                    filed=row["filed"],
                    period_start=row["start"],
                    period_end=row["end"],
                )
            )
    if not output:
        raise ValueError("No matching accepted EPS in recent filings")
    return output


def calendar_events(raw, source, captured):
    """Retain schedule changes by UID. No wall-clock guess for floating timestamps."""
    text = re.sub(r"\r?\n[ \t]", "", raw.decode("utf-8-sig"))
    events = []
    if not text.strip().endswith("END:VCALENDAR"):
        raise ValueError("Partial calendar")
    for section in text.split("BEGIN:VEVENT")[1:]:
        block, boundary, _ = section.partition("END:VEVENT")
        if not boundary:
            raise ValueError("Partial event")
        values = {}
        for line in block.strip().splitlines():
            field, _, value = line.partition(":")
            key = field.split(";")[0]
            if key in {"SUMMARY", "UID", "DTSTART", "STATUS"}:
                if key in values:
                    raise ValueError("Duplicate event field")
                values[key] = (field, value)
        uid = values["UID"][1]
        title = values["SUMMARY"][1]
        field, when = values["DTSTART"]
        dt = datetime.strptime(when.removesuffix("Z"), "%Y%m%dT%H%M%S")
        if when.endswith("Z") and field == "DTSTART":
            dt = dt.replace(tzinfo=UTC)
        elif field in {
            "DTSTART;TZID=America/New_York",
            "DTSTART;TZID=US/Eastern",
            "DTSTART;TZID=Eastern Standard Time",
        } and not when.endswith("Z"):
            dt = dt.replace(tzinfo=ZoneInfo("America/New_York"))
            if dt.utcoffset() != dt.replace(fold=1).utcoffset():
                raise ValueError("Ambiguous calendar time")
        else:
            raise ValueError("Calendar time requires an explicit timezone")
        status = values.get("STATUS", ("", "CONFIRMED"))[1]
        if status not in {"CONFIRMED", "TENTATIVE", "CANCELLED"}:
            raise ValueError("Unknown meeting status")
        events.append(
            _row(
                source,
                uid,
                "schedule",
                uid,
                uid,
                captured,
                kind="withdrawn" if status == "CANCELLED" else "capture",
                scheduled_ns=str(timegm(dt.utctimetuple()) * SECOND),
                title=title,
                status=status,
            )
        )
    if not events:
        raise ValueError("Empty calendar")
    return events


def monetary(raw, captured):
    if b"<!DOCTYPE" in raw.upper():
        raise ValueError("Unexpected XML declarations")
    output = []
    for item in ElementTree.fromstring(raw).findall("./channel/item"):
        title = item.findtext("title") or ""
        url = item.findtext("link") or ""
        if urlsplit(url).netloc != "www.federalreserve.gov" or not url.startswith(
            "https://"
        ):
            raise ValueError("Unexpected monetary release host")
        published = parsedate_to_datetime(item.findtext("pubDate") or "")
        if published.tzinfo is None:
            raise ValueError("Unzoned monetary publication")
        stamp = timegm(published.utctimetuple()) * SECOND
        category = next(
            (
                x
                for x in ("minutes", "projection", "implementation", "statement")
                if x in title.lower()
            ),
            "release",
        )
        key = sha256(url.encode()).hexdigest()
        output.append(
            _row(
                "fomc",
                key,
                category,
                str(published.date()),
                key,
                captured,
                evidence="published",
                when=stamp,
                published_ns=str(stamp),
                source_ref=url,
                document=category,
                title=title,
            )
        )
    if not output:
        raise ValueError("Missing monetary materials")
    return output


class _Meetings(HTMLParser):
    def __init__(self):
        super().__init__()
        self.year = ""
        self.month = ""
        self.field = ""
        self.pairs = []

    def handle_starttag(self, tag, attrs):
        classes = (dict(attrs).get("class") or "").split()
        if "fomc-meeting__month" in classes:
            self.field = "month"
        if "fomc-meeting__date" in classes:
            self.field = "day"

    def handle_data(self, data):
        text = data.strip()
        if not text:
            return
        if match := re.search(r"(20[0-9]{2}) FOMC Meetings", text):
            self.year = match.group(1)
        if self.field == "month":
            self.month = text
        elif self.field == "day" and self.month and self.year:
            self.pairs.append((self.year, self.month, text))
            self.month = ""
        self.field = ""


def meeting_dates(raw, captured):
    parser = _Meetings()
    parser.feed(raw.decode("utf-8"))
    parser.close()
    output = []
    for year, month, days in parser.pairs:
        name = month.split("/")[-1].strip()
        number = next((i for i in range(1, 13) if month_name[i].startswith(name)), None)
        if not number or not re.fullmatch(r"\d{1,2}(?:[-–]\d{1,2})?\*?", days):
            continue
        end = int(re.split("[-–]", days.rstrip("*"))[-1])
        period = str(datetime(int(year), number, end).date())
        output.append(
            _row(
                "fomc-calendar",
                "FOMC",
                "meeting",
                period,
                period,
                captured,
                meeting_days=days,
                month=month,
                precision="date",
            )
        )
    if not output:
        raise ValueError("No recognized meeting dates")
    return output


def survey(raw, source, config, captured):
    host = SURVEYS[source]
    columns = config["columns"]
    if set(columns) != {"period", "value", "formed", "published"}:
        raise ValueError("Incomplete survey mapping")
    kind = "nowcast" if source == "cleveland" else "survey"
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")), strict=True)
    if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
        raise ValueError("Invalid official table")
    output = []
    for entry in reader:
        times = {key: instant(entry[columns[key]]) for key in ("formed", "published")}
        output.append(
            _row(
                source,
                config["series"],
                kind,
                entry[columns["period"]],
                str(times["published"]),
                captured,
                entry[columns["value"]],
                config["unit"],
                kind=kind,
                category=kind,
                evidence="published",
                when=times["published"],
                formed_ns=str(times["formed"]),
                published_ns=str(times["published"]),
                source_ref="https://" + host + config["path"],
            )
        )
    if not output:
        raise ValueError("No observations")
    return output
