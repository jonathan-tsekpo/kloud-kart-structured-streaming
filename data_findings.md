# Data findings — Kloud Kart live shopper feed (Module 5B)

> Draft by Claude from Jonathan's runs and decisions (2026-12-17). Every number is from a recorded run; the source is named next to it. Jonathan to check, edit and own.

## Summary

The live feed is messy in twelve ways. Four of them change the numbers Nana cares about most: the purchase count and purchase value she wants to match Finance.

- **The worst is duplication.** One re-upload of an afternoon, the incident Nana already lived through, added **60 purchases that had already been counted**. It overstated purchase value by **152,182 GHS (+52%)**. Smaller copies arrive every few minutes even without an incident.
- **Next, "purchase" is spelled four ways.** A pipeline that matches only `purchase` loses about **half** of all purchases.
- **Then prices in pesewas.** One row recorded a 386.90 GHS sale as 38,690. That single row inflates a 3-minute window's revenue by about 13%.
- **Then times in five formats**, some unreadable, some hours late. These decide which day a purchase lands on, and Finance compares day by day.

The pipeline handles all twelve. Every row that arrives ends up in exactly one place: stored once, recognised as a copy, or quarantined with a reason. Nothing is dropped silently. Three of 128 purchases are quarantined. Each is listed below, because each one is a judgement call against the Finance match.

**Data used.** Cohort `cohort_1`:
- Run 1: 3 minutes, 60 files, 4,718 rows (`truth/dev/run01.json`).
- The re-upload of run 1: 30 files, 2,291 rows.
- Profile: `work/diagnosis/01_profile_feed.py` → `work/diagnosis/out/run01_profile.txt`.
- Clean run 3 (5 minutes, 100 files, 7,896 rows, `truth/dev/run03.json`, `jobs/logs/run_04.log`) confirmed the same problems at similar rates.

## Reconciliation

Run 1 plus its re-upload, passed through the pipeline (`jobs/logs/run_03.log`, batch 0; the same result in a local test with the re-upload as a separate batch):

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Rows written by the generator (answer key) | 4,718 | | 60 files |
| Rows read by the pipeline from those files | 4,718 | 0 | Every file read in full; no file missed or half-read |
| − Identical copies inside the same files | 4,693 | −25 | Same row twice (F-01) |
| − Quarantined, with a reason | 4,629 | −64 | bad quantity 30, unreadable time 12, ID conflict 12, cut-short row 10 |
| **= Events stored** | **4,629** | | One row per event ID |
| Re-upload: rows read | 2,291 | | 30 files, byte-identical copies under new names |
| − Recognised as already stored | 31 | −2,260 | F-01 |
| − Bad rows already in quarantine | 0 | −31 | Same bad rows; quarantine keeps one copy |
| **= Events stored by the re-upload** | **0** | | |

Check: 4,629 + 25 + 64 = 4,718, and 0 + 2,260 + 31 = 2,291. The scoreboard totals 4,629 events (3,927 views, 577 cart adds, 125 purchases), exactly the stored events.

## Findings, ranked by risk

### F-01: The same event arrives more than once — Severity: Critical

- **What it is:** three kinds.
  - (a) Re-uploads: whole files sent again under new names.
  - (b) Identical rows repeated inside a file.
  - (c) An old event ID reused with different content, in a later file.
- **How I detected it:** counted rows per `event_id` across all files, compared whole-row content, and compared re-uploaded files byte for byte with the originals.
- **Scale:**
  - (a) Re-upload: 30 of 60 files sent again, 2,291 rows, **60 purchases**.
  - (b) Copies inside files: 25 rows in 3 minutes (run 1); 57 in 5 minutes (run 3).
  - (c) Reused IDs: 12 rows in run 1; 22 in run 3.
- **Effect on Nana's numbers:** after one re-upload, a simple count shows **188 purchases instead of 128** and **446,035 GHS instead of 293,852** (+52%). Because the copies have new file names, a pipeline that only remembers which files it has read counts them again.
- **What I did about it:** the database refuses a second copy of any `event_id`, whatever file it comes in. The scoreboard is updated only from rows that were newly stored, in the same transaction. A reused ID with different content keeps the first version and quarantines the later one (`event_id_conflict`, Jonathan's decision A).
- **Residual risk:** if a later version of an event were the true one, we keep the wrong one. No column in the feed marks a row as a correction, so we can't tell. These rows are counted and kept in quarantine for review.

### F-02: Event type spelled 11 ways — Severity: Critical

- **What it is:**
  - Views: `view`, `View`, `PAGE_VIEW`, `product_view`.
  - Cart adds: `add_to_cart`, `cart_add`, `AddToCart`.
  - Purchases: `purchase`, `PURCHASE`, `Purchase`, `checkout`.
- **How I detected it:** counted distinct values of `event_type` (profile).
- **Scale:** of 125 stored purchases, only 62 are spelled `purchase`. There are 22 `PURCHASE`, 21 `checkout` and 20 `Purchase`.
- **Effect on Nana's numbers:** matching only `purchase` **loses half the purchases**, with no error raised. The same applies to views and cart adds, so the cart-without-checkout signal Nana wants would be wrong too.
- **What I did about it:** every spelling is mapped to `view`, `add_to_cart` or `purchase`. The original spelling is kept (`event_type_raw`). An unknown spelling would be quarantined (`unknown_event_type`); none were seen.
- **Residual risk:** a new spelling would land in quarantine rather than be counted. The quarantine count by reason would show it.

### F-03: Some prices are in pesewas — Severity: High

- **What it is:** `currency` = `GHp` with the price 100× larger.
- **How I detected it:** counted distinct `currency` values (profile).
- **Scale:** 51 rows in run 1, of which 1 is a purchase.
- **Effect on Nana's numbers:** that one purchase would have counted as **38,690.00 GHS instead of 386.90**, adding **+38,303 GHS, about 13% of the window's purchase value**.
- **What I did about it:** divided by 100, stored in GHS, flagged `price_in_pesewas`. The original currency is kept.
- **Residual risk:** none known.

### F-04: Event time in five formats; some unreadable, some very late — Severity: High

- **What it is:** the times come in five formats:
  - `2026-12-17 14:21:27` (3,747 rows)
  - `…T…+00:00` (617)
  - epoch milliseconds (253)
  - `17/12/2026 14:21` (79), which is day first and has no seconds
  - unreadable (12): `not_a_date`, `0000-00-00…`, `2026-13-45…`, blank

  Separately, some events arrive late: compared with their file's time, 4,455 rows were within 30 s, 62 were 30 s to 2 min late, 147 were 2 to 60 min late and **23 were more than 1 hour late**, the worst by about 30 hours.
- **How I detected it:** sorted every `event_time` into a format and compared it with the time in the file name (profile).
- **Effect on Nana's numbers:** an unreadable time can't be placed on a day. A late event belongs to an earlier minute or day than it arrives in. Read in the wrong format, or dropped for being late, it moves purchases between days, and Finance compares by day.
- **What I did about it:** all five formats are read as UTC. Unreadable times are quarantined (`bad_event_time`, 12 rows including **1 purchase**). Late events are **kept** and update the minute they belong to on the scoreboard, up to a limit of **48 hours** (the worst seen was about 30 h; quarantine reason `too_late`). Times more than 5 minutes in the future are quarantined (`future_event_time`). The late-data ADR covers this.
- **Residual risk:**
  - `dd/mm/yyyy hh:mm` has no seconds, so those events are rounded down to the minute.
  - An event older than 48 h would be quarantined, not counted.
  - A day's scoreboard can still change after the day ends, so the day's figure is final only once 48 h have passed.

### F-05: Price written as text — Severity: Medium

- **What it is:** `1,240.00` (7), `GHS 240.00` (6), `N/A`, `null` or blank (20).
- **How I detected it:** checked every `unit_price` against a plain-number pattern (profile).
- **Effect on Nana's numbers:** if these rows were dropped, purchases would be lost. If the prices were read as zero, revenue would be understated.
- **What I did about it:** the two clear forms are repaired and flagged. For the 20 unreadable prices the event is **kept**, with an empty price and the flag `price_unreadable`, because a purchase is still a purchase and Finance counts it. One purchase has no price.
- **Residual risk:** the purchase *value* for those rows is unknown. The count is right.

### F-06: Quantity of 0 or below — Severity: Medium

- **What it is:** `quantity` 0, −1 or −2.
- **Scale:** 30 rows in run 1 (31 in the profile; one also had another problem), **1 purchase**. 43 in run 3.
- **Effect on Nana's numbers:** a −2 purchase would subtract revenue, and a 0 would count a sale of nothing.
- **What I did about it:** quarantined (`bad_quantity`). Judgement call: these could be returns, but nothing in the feed says so.
- **Residual risk:** if they are real returns, Finance will count them differently. One purchase is affected.

### F-07: Rows cut short — Severity: Medium

- **What it is:** rows with 4 to 11 columns instead of 12.
- **Scale:** 10 rows in run 1, 21 in run 3. No purchases in run 1.
- **Effect on Nana's numbers:** a careless reader either crashes or shifts columns, so a price could be read as a city.
- **What I did about it:** quarantined (`short_row`), with the original line kept.

### F-08: Files without a header line, or with an extra column — Severity: Medium

- **What it is:** some files have no header (2 in run 1; 4 in run 3). One file in run 3 added an `ab_variant` column.
- **How I detected it:** the answer key's flags, confirmed by the profile.
- **Effect on Nana's numbers:** a reader that always skips the first line loses one real event per headerless file. A fixed 12-column reader rejects or misreads the wider file.
- **What I did about it:** header lines are recognised by their content, not by position. Each file's own header sets how many columns its rows should have.

### F-09: Category label wrong on some rows — Severity: Medium

- **What it is:** 26 rows with labels like `fashion`, `phones & accessories` or `Groceries `. **22 of them name a different category from the product's** (e.g. `fashion` on product 9001, a phone). 4 are just spellings of the right one.
- **How I detected it:** every correctly spelled row puts each of products 9001–9026 in exactly one category. I compared the odd labels against that.
- **Effect on Nana's numbers:** the per-category scoreboard would split counts across fake categories, and fixing only the spelling would still put 22 rows in the wrong category.
- **What I did about it:** the category comes from the product (`products` table). The row's label is used only when the product is unknown.
- **Residual risk:** the product list is built from the feed itself. In production it should come from the shop's own product list.

### F-10: Product missing or unknown — Severity: Low

- **What it is:** a blank `product_id` (23 stored, 1 of them a purchase), or an ID outside the catalogue, 50000–59999 (10 rows).
- **Effect on Nana's numbers:** these events can't be joined to a product. If they were dropped, a purchase would be lost.
- **What I did about it:** kept, with the category taken from the row's own label (which was valid in every such row seen) and flagged. 33 rows in total.

### F-11: City has a region added, sometimes the wrong one — Severity: Low

- **What it is:** `Tema, Greater Accra` and others, including `Sunyani, Greater Accra`, which is the wrong region.
- **Scale:** 4 rows.
- **What I did about it:** removed the suffix and flagged the row.

### F-12: Some files may be seen half-written — Severity: Low (watched, not seen)

- **What it is:** the generator normally writes a hidden temporary file and renames it when it's complete. About 2% of files are instead copied into place, so the pipeline could read one before it's finished. It would then never read the rest, because the file is already on its list of read files.
- **How I detected it:** reading the feed simulator's code.
- **Scale:** **not observed.** Rows read equalled the answer key in every run: run 3 (100 files), and every load-test step up to 640 events/s (1,431 files).
- **What I did about it:** every measured run is reconciled against the generator's answer key, file by file and row by row.
- **Residual risk:** a lost tail of a file would show up as a short row in quarantine and a gap against the answer key.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| No file `events_000001` | Numbering starts at 000002 | The generator adds 1 before naming its first file. There are no gaps after that (2–61, 2–101). |
| 9 events timed after their own file | An event can't happen after its file was written | They are millisecond timestamps; the file name only goes to the second |
| 42% of rows have no `customer_id` | Looks like missing data | Guest shoppers, who aren't logged in |
| A new run of the same cohort repeats every event ID | 4,651 "conflicts" in run 2 | The generator starts the same ID sequence for every run of a cohort. It's a test-tool artefact, so every measured run starts from a clean slate. It also showed the conflict rule refusing them instead of double-counting. |
| Some rows have no `session_id` (31) | Looks like broken tracking | Doesn't affect any of Nana's counts; kept as NULL |

## Could not verify

- **Lagos (453 of 4,629 stored events, about 10%).** Lagos is in Nigeria, not Ghana. It could be real cross-border shoppers or a location error. These events are kept and counted. **Question for Nana:** does Kloud Kart sell to Lagos?
- **Quantity ≤ 0 as returns.** Quarantined; whether Finance treats them as returns is unknown.
- **Which version of a reused event ID is the true one** (F-01 c).
- **Time zone.** All times are treated as UTC (Ghana uses UTC, and the ISO times say `+00:00`). The other formats carry no zone.
- **The product list** comes from the feed, not from the shop's own product list.
