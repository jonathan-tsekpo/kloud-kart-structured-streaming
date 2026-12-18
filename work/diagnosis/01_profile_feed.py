"""
01_profile_feed.py - profile the raw 5B feed BEFORE any Spark code.

Reads every events_*.csv in a landing folder (plain Python, standard library
only) and, if given, the generator's --emit-truth manifest. Prints counts for
each kind of problem found in the data itself, so every finding in
data_findings.md has a number and a way it was detected.

    python work/diagnosis/01_profile_feed.py --landing ./landing \
        --truth truth/dev/run01.json > work/diagnosis/out/run01_profile.txt

Read-only: it never moves, renames or edits a landed file.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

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
UTC = dt.timezone.utc
NAME_RE = re.compile(r"^events_(\d{6})_(\d{8}T\d{6})\.csv$")


def classify_time(s: str):
    """Return (format_label, parsed UTC datetime or None)."""
    s = s.strip()
    if s == "":
        return "blank", None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", s):
        try:
            return "iso_space", dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
        except ValueError:
            return "iso_space_INVALID", None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00", s):
        try:
            return "iso_T_offset", dt.datetime.fromisoformat(s)
        except ValueError:
            return "iso_T_INVALID", None
    if re.fullmatch(r"\d{12,14}", s):
        return "epoch_millis", dt.datetime.fromtimestamp(int(s) / 1000, UTC)
    if re.fullmatch(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}", s):
        try:
            return "dd/mm/yyyy_hh:mm", dt.datetime.strptime(s, "%d/%m/%Y %H:%M").replace(tzinfo=UTC)
        except ValueError:
            return "ddmmyyyy_INVALID", None
    return "unrecognised", None


def is_price(s: str) -> bool:
    return re.fullmatch(r"\d+(\.\d+)?", s.strip()) is not None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--landing", type=Path, default=Path("./landing"))
    ap.add_argument("--truth", type=Path)
    a = ap.parse_args()

    files = sorted(a.landing.glob("events_*.csv"))
    hidden = sorted(p.name for p in a.landing.iterdir() if p.name.startswith("."))
    truth = json.loads(a.truth.read_text()) if a.truth else None
    tfiles = {f["file"]: f for f in truth["files"]} if truth else {}

    out = print
    out(f"# Feed profile: {a.landing}  ({len(files)} files)")
    if truth:
        out(f"truth manifest: cohort={truth['cohort']} batches={truth['batches']} rows={truth['rows']}")
    out(f"hidden/partial files present: {len(hidden)} {hidden[:5]}")

    # ---------------------------------------------------------- file level
    seqs = []
    file_issues = Counter()
    data_rows_total = 0
    rows_by_file = {}
    all_rows = []  # (file, line_no, fields)
    for p in files:
        m = NAME_RE.match(p.name)
        if not m:
            file_issues["bad_name"] += 1
            continue
        seqs.append(int(m.group(1)))
        with p.open(newline="", encoding="utf-8") as fh:
            lines = list(csv.reader(fh))
        has_header = bool(lines) and lines[0][:1] == ["event_id"]
        header = lines[0] if has_header else None
        body = lines[1:] if has_header else lines
        if not has_header:
            file_issues["no_header_line"] += 1
        elif header != HEADER:
            extra = header[len(HEADER) :] if header[: len(HEADER)] == HEADER else header
            file_issues[f"header_differs:{extra}"] += 1
        rows_by_file[p.name] = len(body)
        data_rows_total += len(body)
        for i, f in enumerate(body, start=2 if has_header else 1):
            all_rows.append((p.name, i, f, len(header) if header else len(HEADER)))

    gaps = sorted(set(range(min(seqs), max(seqs) + 1)) - set(seqs)) if seqs else []
    out(f"\n## Files\nsequence range {min(seqs)}..{max(seqs)}, missing numbers: {gaps}")
    for k, v in sorted(file_issues.items()):
        out(f"  {k}: {v} file(s)")
    out(f"data rows (lines after any header): {data_rows_total}")

    if truth:
        missing = sorted(set(tfiles) - set(rows_by_file))
        extra = sorted(set(rows_by_file) - set(tfiles))
        diff = [
            (n, tfiles[n]["rows"], rows_by_file[n])
            for n in tfiles
            if n in rows_by_file and tfiles[n]["rows"] != rows_by_file[n]
        ]
        out(
            f"vs truth: files in truth not landed={missing}; landed not in truth={extra}; "
            f"row-count mismatches={diff[:10]}"
        )
        out(
            f"truth flags: no-header files={[n for n, f in tfiles.items() if not f['header']]}; "
            f"extra-column files={[n for n, f in tfiles.items() if f['extra_column']]}"
        )

    # ----------------------------------------------------------- row level
    width = Counter()
    short_rows = []
    ids = defaultdict(list)  # event_id -> [(file, line, tuple(fields))]
    fmt = Counter()
    late = Counter()
    etype = Counter()
    category = Counter()
    prod_cat = defaultdict(Counter)
    prod_blank = prod_unknown = 0
    qty_bad = Counter()
    price_bad = Counter()
    currency = Counter()
    city = Counter()
    session_blank = customer_blank = 0
    device = Counter()

    for fname, line, f, expected in all_rows:
        width[len(f)] += 1
        if len(f) < len(HEADER):
            short_rows.append((fname, line, len(f)))
            continue
        f = f[: len(HEADER)]
        (eid, et, sid, cid, pid, cat, typ, qty, price, cur, dev, cty) = f
        ids[eid].append((fname, line, tuple(f)))
        label, ts = classify_time(et)
        fmt[label] += 1
        m = NAME_RE.match(fname)
        landed = dt.datetime.strptime(m.group(2), "%Y%m%dT%H%M%S").replace(
            tzinfo=UTC
        )  # generator names files in local time; UTC here
        if ts is not None:
            lag = (landed - ts).total_seconds()
            if lag < 0:
                late[
                    "after file-name second (sub-second epoch, harmless)"
                    if lag > -1
                    else "event after file time by >1 s (clock skew?)"
                ] += 1
            elif lag <= 30:
                late["0-30 s"] += 1
            elif lag <= 120:
                late["30 s-2 min"] += 1
            elif lag <= 3600:
                late["2-60 min"] += 1
            else:
                late["> 1 h"] += 1
        etype[typ] += 1
        category[cat] += 1
        if pid.strip() == "":
            prod_blank += 1
        else:
            prod_cat[pid][cat] += 1
            if not (pid.isdigit() and 9001 <= int(pid) <= 9099):
                prod_unknown += 1
        try:
            q = int(qty)
            if q <= 0:
                qty_bad[f"<=0 ({q})"] += 1
        except ValueError:
            qty_bad[f"not a number ({qty!r})"] += 1
        if not is_price(price):
            price_bad[repr(price)] += 1
        currency[cur] += 1
        city[cty] += 1
        device[dev] += 1
        session_blank += sid.strip() == ""
        customer_blank += cid.strip() == ""

    n = sum(len(v) for v in ids.values())
    out(f"\n## Row shape\nfields per row: {dict(sorted(width.items()))}")
    out(f"short rows (fewer than 12 fields): {len(short_rows)} e.g. {short_rows[:5]}")

    exact = same_id_diff = 0
    cross_file = 0
    for eid, occ in ids.items():
        if len(occ) > 1:
            contents = {o[2] for o in occ}
            if len(contents) == 1:
                exact += len(occ) - 1
            else:
                same_id_diff += len(occ) - 1
            if len({o[0] for o in occ}) > 1:
                cross_file += len(occ) - 1
    out(f"\n## Duplicates (on event_id), rows with 12+ fields = {n}")
    out(f"distinct event_ids: {len(ids)}; extra copies: {n - len(ids)}")
    out(f"  exact copies (whole row identical): {exact}")
    out(f"  same event_id, different content:   {same_id_diff}")
    out(f"  extra copies whose twin is in another file: {cross_file}")

    out(f"\n## event_time formats\n{dict(fmt.most_common())}")
    out(f"lateness (file-name time minus event_time):\n{dict(late.most_common())}")
    out(f"\n## event_type spellings\n{dict(etype.most_common())}")
    out(f"\n## category spellings\n{dict(category.most_common())}")
    multi = {p: dict(c) for p, c in prod_cat.items() if len(c) > 1}
    out(f"products seen with more than one category label: {len(multi)}")
    for p, c in list(multi.items())[:5]:
        out(f"  {p}: {c}")
    out(f"\n## product_id\nblank: {prod_blank}; outside 9001-9099: {prod_unknown}")
    out(f"distinct product_ids: {len(prod_cat)}")
    out(f"\n## quantity problems\n{dict(qty_bad)}")
    out(f"\n## unit_price not a plain number\n{dict(price_bad)}")
    out(f"\n## currency\n{dict(currency)}")
    out(f"\n## city\n{dict(city.most_common())}")
    out(f"\n## device\n{dict(device.most_common())}")
    out(
        f"\n## blanks\nsession_id blank: {session_blank}; customer_id blank: {customer_blank} "
        f"({customer_blank / max(n, 1):.1%})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
