"""
kk_clean.py - turn raw feed lines into clean events or quarantine records.

Plain Python, no Spark, so every rule can be tested on its own and the
streaming job stays small. Used by stream_events.py inside foreachBatch.

DRAFT (Claude, 2026-12-17) from Jonathan's decisions; every rule below is a
judgement call listed in data_findings.md / the ADRs.
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import re
from dataclasses import dataclass, field

UTC = dt.timezone.utc
HEADER = [
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
]

# --- late data rule (decision pending: Jonathan) --------------------------
LATE_LIMIT = dt.timedelta(hours=48)  # older than this vs file landing -> quarantine
FUTURE_LIMIT = dt.timedelta(minutes=5)  # newer than this vs file landing -> quarantine

EVENT_TYPES = {
    "view": "view",
    "product_view": "view",
    "page_view": "view",
    "add_to_cart": "add_to_cart",
    "cart_add": "add_to_cart",
    "addtocart": "add_to_cart",
    "purchase": "purchase",
    "checkout": "purchase",
}
CATEGORIES = {  # normalised spelling -> official name (used only when the product is unknown)
    "phones and accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}


def _norm_cat(s: str) -> str | None:
    return CATEGORIES.get(re.sub(r"\s+", " ", s.strip().lower().replace("&", "and")))


def parse_event_time(s: str) -> dt.datetime | None:
    """Five formats seen in the feed; all treated as UTC. None = unreadable."""
    s = s.strip()
    try:
        if re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", s):
            return dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00", s):
            return dt.datetime.fromisoformat(s)
        if re.fullmatch(r"\d{12,14}", s):
            return dt.datetime.fromtimestamp(int(s) / 1000, UTC)
        if re.fullmatch(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}", s):  # day first, no seconds
            return dt.datetime.strptime(s, "%d/%m/%Y %H:%M").replace(tzinfo=UTC)
    except ValueError:
        return None
    return None


def parse_price(s: str, currency: str) -> tuple[float | None, str | None]:
    """Return (price in GHS, issue). Unambiguous text is repaired; the rest is NULL."""
    t = s.strip()
    issue = None
    if re.fullmatch(r"GHS\s*\d+(\.\d+)?", t):
        t, issue = t[3:].strip(), "price_had_GHS_prefix"
    elif re.fullmatch(r"\d{1,3}(,\d{3})+(\.\d+)?", t):
        t, issue = t.replace(",", ""), "price_had_thousands_comma"
    if not re.fullmatch(r"\d+(\.\d+)?", t):
        return None, "price_unreadable"
    value = float(t)
    if currency.strip() == "GHp":
        return round(value / 100, 2), "price_in_pesewas"
    if currency.strip() != "GHS":
        return None, f"unknown_currency:{currency.strip()}"
    return round(value, 2), issue


@dataclass
class Result:
    events: list[dict] = field(default_factory=list)  # candidates for shopper_events
    quarantine: list[dict] = field(default_factory=list)
    exact_copies_in_batch: int = 0  # identical rows seen twice in this batch
    header_lines: int = 0


def clean_batch(lines: list[tuple[str, str, dt.datetime]], products: dict[int, str]) -> Result:
    """lines = [(raw_line, file_name, file_landed_at)], in file-name order.

    File header lines are recognised by content. A file's own header decides
    how many columns its rows should have (some files add 'ab_variant');
    files without a header are assumed to use the standard 12 columns.
    """
    res = Result()
    width_by_file: dict[str, int] = {}
    for raw, fname, _ in lines:
        if raw.startswith("event_id,"):
            width_by_file[fname] = len(next(csv.reader([raw])))

    seen: dict[str, str] = {}  # event_id -> fingerprint kept in this batch
    for raw, fname, landed in lines:
        if raw.startswith("event_id,"):
            res.header_lines += 1
            continue
        if raw.strip() == "":
            continue
        fields = next(csv.reader([raw]), [])
        expected = width_by_file.get(fname, len(HEADER))

        def q(reason, eid=None, raw=raw, fname=fname, landed=landed):
            # values passed in as defaults: q() is called within this loop step
            res.quarantine.append(
                {
                    "reason": reason,
                    "event_id": eid,
                    "raw_fields": raw,
                    "source_file": fname,
                    "file_landed_at": landed,
                }
            )

        if len(fields) < expected:
            q("short_row", fields[0] if fields else None)
            continue
        f = dict(zip(HEADER, fields[: len(HEADER)]))
        eid = f["event_id"].strip()
        if not eid:
            q("missing_event_id")
            continue
        fp = hashlib.md5("\x1f".join(fields[: len(HEADER)]).encode()).hexdigest()
        if eid in seen:
            if seen[eid] == fp:
                res.exact_copies_in_batch += 1
            else:
                q("event_id_conflict", eid)  # decision A: keep the first
            continue

        etype = EVENT_TYPES.get(f["event_type"].strip().lower())
        if etype is None:
            q("unknown_event_type", eid)
            continue
        ts = parse_event_time(f["event_time"])
        if ts is None:
            q("bad_event_time", eid)
            continue
        if landed - ts > LATE_LIMIT:
            q("too_late", eid)
            continue
        if ts - landed > FUTURE_LIMIT:
            q("future_event_time", eid)
            continue
        try:
            qty = int(f["quantity"])
        except ValueError:
            q("bad_quantity", eid)
            continue
        if qty <= 0:
            q("bad_quantity", eid)
            continue

        issues = []
        pid_txt = f["product_id"].strip()
        pid = int(pid_txt) if pid_txt.isdigit() else None
        if pid is not None and pid in products:
            category, source = products[pid], "product"
        else:
            issues.append("missing_product" if pid is None else "unknown_product")
            category, source = _norm_cat(f["category"]), "row_label"
            if category is None:
                q("no_category", eid)
                continue
        price, p_issue = parse_price(f["unit_price"], f["currency"])
        if p_issue:
            issues.append(p_issue)
        city = f["city"].strip()
        if city.endswith(", Greater Accra"):
            city = city[: -len(", Greater Accra")]
            issues.append("city_had_region_suffix")

        seen[eid] = fp
        res.events.append(
            {
                "event_id": eid,
                "event_time": ts,
                "event_type": etype,
                "event_type_raw": f["event_type"],
                "session_id": f["session_id"].strip() or None,
                "customer_id": f["customer_id"].strip() or None,
                "product_id": pid,
                "category": category,
                "category_source": source,
                "quantity": qty,
                "unit_price_ghs": price,
                "currency_raw": f["currency"].strip(),
                "device": f["device"].strip() or None,
                "city": city or None,
                "source_file": fname,
                "file_landed_at": landed,
                "data_issues": ";".join(issues) or None,
                "raw_fingerprint": fp,
            }
        )
    return res
