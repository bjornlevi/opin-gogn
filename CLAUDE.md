# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Quick Start

### Development
```bash
make dev                    # Run Flask dev server on :5002
make install               # Set up .venv and install dependencies
```

### Data Pipeline
```bash
# Incremental update: downloads new data since last known date
make pipeline

# Full refresh: deletes existing data and redownloads everything
make pipeline RESET=1

# Individual sources
make rikid-pipeline        # Update Rikið (requires API or manual download)
make reykjavik-pipeline    # Update Reykjavík from CKAN API
make anomalies            # Rebuild anomaly detection for both sources
```

### Data Sources

**Reykjavík** (✓ Fully Automated):
- Source: `https://gagnagatt.reykjavik.is/dataset/arsuppgjor` (CKAN API)
- Downloads CSV files for 2014-2025+ automatically
- Script: `scripts/download_reykjavik.py`
- Status: Ready to use with `make reykjavik-pipeline`

**Rikið** (✓ Fully Automated):
- Source: `https://opnirreikningar.is/rest/csvExport` (REST API)
- Downloads XLSX files in monthly chunks (handles 500k record limit)
- Script: `scripts/download_rikid.py`
- Status: Ready to use with `make rikid-pipeline`
- Example: `make rikid-pipeline FROM=2024-01-01 TO=2024-12-31`

**Ríkisfjármál (heildartölur A1-hluta)** (✓ Mostly automated):
- Feeds `/opinber-fjarmal/` ("Opinber fjármál" tab; old `/rikisreikningur/throun` redirects) (GDP, total revenue/expenditure, balance)
- Ríkisreikningur PDFs listed in `reference/rikisfjarmal/rikisreikningur_heimildir.csv` (island.is blocks scripts; add each new year's URL by hand)
- Fjárlög, fjáraukalög, fjármálaáætlanir: Alþingi XML API (`althingi.is/altext/xml/thingmalalisti/`), both bill and enacted versions (enacted = „lög/þál. í heild“ or „(samhlj.)“)
- Fjármálaáætlanir 2017–2021 … 2022–2026 use the table „Rekstraryfirlit/Fjárstreymisyfirlit fyrir A-hluta ríkissjóðs“; from 2023–2027 „Rekstraryfirlit fyrir ríkissjóð (A1-hluta)“ — both parsed
- Ríkisreikningur 2017 has no GFS table (only the IPSAS-style rekstrarreikningur), so 2017 resolves to fjárlög + fjáraukalög; fjáraukalög 2022 don't parse (no effect: rr 2022 exists)
- GDP: Hagstofa PX API (THJ01102 actuals, THJ07000 forecast)
- Script: `scripts/rikisfjarmal.py`; output `reference/rikisfjarmal/heildartolur.csv` + `vlf.csv` is committed (server needs no pdftotext)
- Pre-2017 years come from `reference/rikisfjarmal/handvirkt.csv`: ríkisreikningur totals hand-extracted from older (pre-GFS) state accounts
- Resolution rule (in `resolve_fjarmal_year()` in app.py): ríkisreikningur → else latest fjármálaáætlun, overridden by latest fjárlög version. Fjáraukalög are parsed and listed but NOT added (user decision 2026-12-16: prefer waiting for ríkisreikningur)
- Status: `make rikisfjarmal-pipeline`

**Fylgirit fjárlaga (fjárheimildir per ríkisaðili/viðfang)** (✓ Mostly automated):
- Feeds `/opinber-fjarmal/fjarheimildir`: (1) "núverandi staða" per liður/year from the best source — ríkisreikningur → fjárlög → frumvarp → áætlun; in a year that has full-year ríkisreikningur ONLY rr counts (a liður absent from rr gets nothing — otherwise renamed/moved agencies were double-counted, e.g. Hugverkastofa 17-515 → 02-232, and varasjóðir like 09-989 Almennur varasjóður 45,6 bn in 2024 were counted although distributed to other liðir); (2) `?ar=Y` compares year Y across every source that covered it (áætlun in earlier fylgirit, frumvarp, fjárlög, ríkisreikningur), by málefnasvið, liður or viðfang; (3) `?lidur=` shows a liður year by year from áætlun to ríkisreikningur
- Rule: a fylgirit for year S is only used for S itself (frumvarp/fjárlög S) and forward áætlun years; its backward columns (Reikningur S-2, Fjárlög S-1) are NOT used — the correct figure for a past year is ríkisreikningur. Exception: if the approved fjárlög fylgirit for Y is missing/unparseable, the "Fjárlög Y" column of the Y+1 fylgirit is used and marked (`varaleid`)
- `make rikisreikningur-pipeline` builds `rikisreikningur_combined.parquet` from the hand-downloaded CSVs with DuckDB (`scripts/prepare_rikisreikningur.py`), one file sorted at a time, so it runs on a small server; memory cap `RR_MEMORY` (default 512MB; 256MB tested ≈ 355 MB RSS). The old pandas version was OOM-killed on the server
- Ríkisreikningur comes from `rikisreikningur_combined.parquet` (gjöld: TegundL2Numer >= 50 or null), mapped to fylgirit liðir by StofnunNumer = liður without dash + málaflokkur (nearest fylgirit year wins); unmapped rows are inter-entity eliminations (99xxx). Built once in `load_fjarheimildir()` and cached until files change
- Partial years (file `Rikisreikningur_gogn_YYYY_MM.csv` → is_partial_year) are never used in "staða"; the year comparison shows them as an extra column "Ríkisreikningur jan–<mán> YYYY" with "Nýtt af fjárlögum" %, without annualising
- Known open-data issue: in Rikisreikningur_gogn_2015–2024.csv (as downloaded 2026-07-01), 06501 Fangelsismálastofnun is exactly ~4× the ríkisreikningur PDF; 2025 is correct. The app shows the data as published (no correction); the year comparison highlights >50% rr-vs-fjárlög deviations
- PDF URLs listed in `reference/rikisfjarmal/fylgirit_heimildir.csv` (ar, utgafa=fjarlog|frumvarp); add each new fylgirit by hand (stjornarradid.is `fjarlog-fyrir-arid-ÁÁÁÁ/skjol-og-gogn/`)
- Script: `scripts/fylgirit.py` parses the 5-column multi-year table (e.g. Reikningur 2024 · Fjárlög 2025 · Fjárlög 2026 · Áætlun 2027 · Áætlun 2028) with `pdftotext -layout`; values are assigned to columns by position because older PDFs leave zeros blank
- `parse_best()` also tries `pdftotext -raw` (values in order, „-“ = 0) and uses it when it reads clearly more viðföng: frumvarp 2024 and 2025 draw every line twice (hidden text) and some pages contain the whole page twice; the copy (A/B) whose liðir best match their viðfang sums is used, and liðir missing or misplaced in it are taken from the other copy when that makes the málaflokkur match its own total line (`merge_copies`). Rotated pages (first page of fjárlög 2022) are rebuilt from `-bbox` word coordinates
- Output `reference/rikisfjarmal/fylgirit.parquet` is committed; column `lykill` links a liður across years when its number or name changes (union-find on málaflokkur+heiti / málaflokkur+númer)
- Fjárlög 2021 and frumvarp 2022 come from althingi.is (altext/pdf/ÞING/fylgiskjol/); approved fjárlög 2022 from Stjórnartíðindi B 2022 nr. 24 (urlausnir.is; „Nr. 24“ in headers, one page with only 3 columns, one rotated page) — total 1.217,9, same as the 2023 docs
- Known source errors go in `reference/rikisfjarmal/fylgirit_villur.csv` (skjal_ar, lidur, dalkur, ar, skyring); the app skips those values when picking and shows them struck through among raw values (e.g. HÍ reikningur 2020 in the 2022 fylgirit: 32.049 vs ~23.7 bn in ríkisreikningur)
- Check: every málaflokkur line should equal the sum of its liðir. Negative values may be printed in parentheses „(7,8)“ (frumvarp 2024); the raw-mode repeat check compares liður + values + first viðfang, because varasjóðir (xx-998) can have identical values in two málaflokkar. Only remaining mismatch: fjárlög 2022 28.30 áætlun 2023/2024 — the Stjórnartíðindi page with 07-831 has only 3 columns, so those values simply aren't in the document (left missing, not 0)
- Known gaps: fylgirit for 2017 (both) and frumvarp 2020 not listed. The budget bills themselves (althingi þskj. 1) only go down to málaflokkur, not ríkisaðili
- Status: `make fylgirit-pipeline` (also run by `make rikisfjarmal-pipeline`)

### Production
```bash
gunicorn wsgi:app          # WSGI entry point for production deployment
```

## Architecture Overview

**Opin Gogn** combines procurement data from two Icelandic sources:

1. **Rikið** (Central Government) — `data/rikid/parquet/opnirreikningar_with_corrections.parquet`
   - No native `year` column; computed from "Dags.greiðslu" (payment date)
   - Columns: Kaupandi (buyer), Birgi (seller), Tegund (type), Upphæð línu (amount), Dags.greiðslu, Númer reiknings
   - Anomalies: `anomalies_flagged.parquet`, `anomalies_yearly_all.parquet`

2. **Reykjavík** (Municipality) — `data/reykjavik/processed/arsuppgjor_combined_with_corrections.parquet`
   - Has native `year` column
   - Columns include: `raun` (amount in Icelandic number format, `.` for thousands), hierarchical org codes (`samtala0-3`) and type codes (`tegund0-3`)
   - Anomalies: `anomalies_flagged.parquet`, `anomalies_yoy_all.parquet`

### Data Access Pattern

All database access is in-memory DuckDB:

- `open_rikid_con()` — Connect to rikid data with computed `year` column
- `open_con()` — Connect to any parquet file (defaults to view name "data")
- `build_where()` — Construct parameterized WHERE clauses from filter pairs, skipping "all" values

Example:
```python
con = open_rikid_con(RIKID_DATA)
where, params = build_where([("year", 2024), ("Tegund", "type")])
result = con.execute(f"SELECT ... FROM data {where}", params).fetchall()
```

### Route Structure

All routes are in `app.py`. Each source has parallel endpoints:

**Rikið:**
- `/rikid/` — Explorer with pagination, filters, yearly/type/buyer breakdowns
- `/rikid/analysis` — Interactive tables with sums by category
- `/rikid/anomalies` — Flagged anomalies with details
- `/rikid/reports` — Static annual reports

**Reykjavík:**
- `/reykjavik/` — Explorer (same pattern as rikid)
- `/reykjavik/analysis` — Interactive tables
- `/reykjavik/anomalies` — Anomalies (YoY format)
- `/reykjavik/reports` — Static reports

**Home:**
- `/` — Overview with yearly charts and headline stats for both sources

All routes support filtering via query parameters (e.g., `?year=2024&buyer=X&seller=Y`). The `build_where()` function filters out "all" values automatically.

## Key Patterns

### Number Formatting

Icelandic convention: dot for thousands, no decimals.

```python
fmt(value)        # Float → "1.234.567"
fmt_pct(value)    # Float → "+1.5%"
```

### Column Display Names

Two mapping dicts for user-facing column names:

- `RIKID_DISPLAY` — Maps internal rikid columns to display labels
- `RKV_DISPLAY` — Maps reykjavik columns to display labels

### Amount Expressions

Amount extraction varies per source:

- **Rikið**: Direct `"Upphæð línu"` column
- **Reykjavík**: `TRY_CAST(REPLACE(REPLACE(raun, '.', ''), ',', '.') AS DOUBLE)` (handles Icelandic number format)

### Corrections & Anomalies

Both sources have correction-detection scripts that flag reversals and add an `is_correction` column:

- `scripts/detect_corrections.py` — Rikið corrections
- `scripts/detect_corrections_reykjavik.py` — Reykjavík corrections

Routes can show/hide corrections via `show_corrections` query parameter.

## Template Structure

Templates in `templates/`:

- **base.html** — Master template with navigation, CSS, Jinja globals (fmt, fmt_pct)
- **home.html** — Landing page with yearly charts, headline stats
- **explorer.html** — Data table with pagination, filters, breakdowns
- **analysis.html** — Interactive category-sum tables
- **anomalies.html** — Flagged anomalies with drill-down
- **reports.html** — Static annual reports

**Color scheme:**
- Rikið: Blue (#2563eb)
- Reykjavík: Teal (#0d9488)

## Configuration

Environment variables override default data paths:

- `RIKID_PARQUET` — Rikið main data (default: `data/rikid/parquet/opnirreikningar_with_corrections.parquet`)
- `RIKID_ANOMALIES` — Rikið flagged anomalies
- `RIKID_ANOMALIES_ALL` — Rikið yearly anomalies
- `REYKJAVIK_PARQUET` — Reykjavík main data
- `REYKJAVIK_ANOMALIES` — Reykjavík flagged anomalies
- `REYKJAVIK_ANOMALIES_ALL` — Reykjavík YoY anomalies
- `PREFIX` — URL prefix for reverse proxy deployments (e.g., `/app/`)

## Dependencies

- **flask** >= 3.0.3 — Web framework
- **duckdb** >= 1.0.0 — In-memory SQL database
- **gunicorn** — WSGI server

Jinja2 is included with Flask; Chart.js is loaded from CDN.

## Common Development Tasks

**Restart the dev server:** Changes to `app.py` auto-reload; restart for dependency changes.

**Add a new route:**
1. Define route in `app.py` within `create_app()`
2. Query data using `open_rikid_con()` or `open_con()`
3. Use `build_where()` to construct filter clauses
4. Render a template, passing data and context

**Modify a template:** Changes reflect instantly in dev mode; check `base.html` for shared CSS/globals.

**Rebuild pipeline data:** Run `make pipeline` or specific source pipelines. Auto-detect respects the latest rikid date; reykjavik is always fully refreshed.

**Check pipeline date range:** `scripts/rikid_max_date.py` returns the first day of the latest month in rikid data.
