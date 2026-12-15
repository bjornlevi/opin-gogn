#!/usr/bin/env python3
"""Lesa fjárveitingar eftir ríkisaðilum og viðföngum úr fylgiritum fjárlaga.

Fylgirit með fjárlögum (og frumvörpum til fjárlaga) innihalda yfirlit
„Fjárveitingar eftir málefnasviðum, málaflokkum, ríkisaðilum og verkefnum“ með
fimm dálkum, t.d. Reikningur 2024 · Fjárlög 2025 · Fjárlög 2026 · Áætlun 2027 ·
Áætlun 2028 (rekstrargrunnur, m.kr., verðlag hvers árs). Sú tafla er lesin hér
fyrir hvert viðfang.

Heimildir: PDF-skjöl skráð í reference/rikisfjarmal/fylgirit_heimildir.csv
(ar, utgafa = fjarlog|frumvarp, slod, skjal). Stjórnarráðið birtir þau undir
fjarlog-fyrir-arid-ÁÁÁÁ/skjol-og-gogn/ eða .../fylgirit/; bæta þarf nýjum
slóðum við í höndunum.

Úttak (vistað í git svo vefþjónn þurfi hvorki pdftotext né niðurhal):
  reference/rikisfjarmal/fylgirit.parquet — ein lína per (skjal, viðfang, dálkur);
  `lykill` tengir sama lið milli ára þótt númer eða heiti breytist.

PDF-skjöl eru geymd í skyndiminni (data/rikisfjarmal/pdf/) eins og í
rikisfjarmal.py. Krefst `pdftotext` (poppler-utils).
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import Counter
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from rikisfjarmal import REF, fetch_pdf_text  # noqa: E402

HEIMILDIR = REF / "fylgirit_heimildir.csv"
OUT = REF / "fylgirit.parquet"

NCOL = 5
DEBUG = False
MIN_VIDFONG = 300  # færri viðföng = skjal sem les ekki rétt
MIN_PREFIX = 20   # styttri heiti eru ekki samræmd (t.d. „Ýmis verkefni“)
DALKAR = {"reikningur": "reikningur", "heimildir": "heimildir", "fjárlög": "fjarlog",
          "frumvarp": "frumvarp", "áætlun": "aaetlun"}

# Tölur í töflunni hafa alltaf einn aukastaf; blaðsíðutal (heiltala) passar ekki.
VAL_RE = re.compile(r"(?<![\d.,])-?\d{1,3}(?:\.\d{3})*,\d(?![\d,])")
CODE_RE = re.compile(r"^\s*(?P<code>\d{2}-\d{3}|\d{2}\.\d{2}|\d{3}|\d{2})\s+(?P<rest>\S.*)$")
YEARS_RE = re.compile(r"m\.kr\.\s+((?:(?:19|20)\d\d\S*\s*){%d})\s*$" % NCOL)


def parse_val(s: str) -> float:
    return float(s.replace(".", "").replace(",", "."))


def clean_name(s: str) -> str:
    s = re.sub(r"(?:\s*\.){2,}.*$", "", s)  # punktalína og allt sem á eftir kemur
    return " ".join(s.split()).rstrip(" .")


def page_header(lines: list[str]) -> list[tuple[str, int, int]] | None:
    """Dálkar fjölárayfirlitsins á síðunni: [(dálkur, ár, hægri brún), ...].

    Tölurnar eru hægrijafnaðar undir ártölunum, svo hægri brún ártalsins segir
    til um dálkinn. Í eldri fylgiritum eru núll skilin eftir auð.
    """
    for i, line in enumerate(lines):
        words = [w for w in line.split() if not w.isdigit()]  # blaðsíðutal á hauslínu
        labels = [DALKAR.get(w.lower()) for w in words]
        if len(words) == NCOL and all(labels):
            for nxt in lines[i + 1:i + 3]:
                m = YEARS_RE.search(nxt)
                if m:
                    toks = list(re.finditer(r"\S+", nxt[m.start(1):]))
                    return [(lab, int(t.group()[:4]), m.start(1) + t.start() + 4)
                            for lab, t in zip(labels, toks)]
    return None


def assign_columns(found: list[tuple[int, float]], cols) -> list[float] | None:
    """Raða (hægri brún, gildi) á dálka; None ef tvö gildi lenda í sama dálki."""
    out: list[float | None] = [None] * len(cols)
    for end, val in found:
        j = min(range(len(cols)), key=lambda k: abs(end - cols[k][2]))
        if out[j] is not None:
            return None
        out[j] = val
    return [v if v is not None else 0.0 for v in out]


def data_columns(records: list[list], cols):
    """Staðsetning dálka út frá línum síðunnar sem hafa öll gildin.

    Ártalalínan er stundum hliðruð miðað við tölurnar (t.d. frumvarp 2021),
    svo miðgildi hægri brúnar í fullskipuðum línum er traustara.
    """
    full = [f for _, _, f in records if len(f) == len(cols)]
    if len(full) < 3:
        return cols
    ends = [sorted(f[j][0] for f in full)[len(full) // 2] for j in range(len(cols))]
    return [(c[0], c[1], e) for c, e in zip(cols, ends)]


def parse_doc(text: str) -> tuple[list[dict], Counter]:
    """Allar viðfangalínur fjölárayfirlitsins í einu skjali."""
    stats: Counter = Counter()
    out: dict[tuple, dict] = {}
    lidir: dict[tuple, list[float]] = {}  # liðarlínur, til að sannreyna summu viðfanga
    ctx = {"malefnasvid": None, "malefnasvid_heiti": None,
           "malaflokkur": None, "malaflokkur_heiti": None,
           "lidur": None, "lidur_heiti": None}

    for page in text.split("\f"):
        lines = page.splitlines()
        cols = page_header(lines)
        if not cols:
            if re.search(r"Reikningur.*(Fjárlög|Frumvarp)", page) and CODE_RE.search(page):
                stats["sidur_an_hauss"] += 1
            continue
        stats["sidur"] += 1

        # Safna færslum: lína sem byrjar á kóða + framhaldslínur (langt heiti).
        # Hver færsla: [kóði, texti, [(hægri brún, gildi), ...]]
        records: list[list] = []
        for line in lines:
            m = CODE_RE.match(line)
            vals = [(v.end(), parse_val(v.group())) for v in VAL_RE.finditer(line)]
            if m and not YEARS_RE.search(line):
                cut = vals and min(v.start() for v in VAL_RE.finditer(line))
                records.append([m["code"], (line[m.start("rest"):cut] if vals else m["rest"]), vals])
            elif records and line.strip() and not records[-1][2]:
                # Heiti sem nær yfir fleiri en eina línu; tölurnar koma síðar.
                cut = vals and min(v.start() for v in VAL_RE.finditer(line))
                records[-1][1] += " " + (line[:cut] if vals else line).strip()
                records[-1][2] = vals

        cols = data_columns(records, cols)
        for code, rest, found in records:
            name = clean_name(rest)
            # Yfirlínur uppfæra samhengið þótt tölurnar hafi ekki lesist.
            if "-" in code:
                ctx["lidur"], ctx["lidur_heiti"] = code, name
                stats["lidir"] += 1
                lv = assign_columns(found, cols) if found else None
                if lv is not None:
                    lidir.setdefault((ctx["malaflokkur"], code), lv)
                continue
            if "." in code:
                ctx["malaflokkur"], ctx["malaflokkur_heiti"] = code, name
                ctx["lidur"] = ctx["lidur_heiti"] = None
                continue
            if len(code) == 2:
                ctx["malefnasvid"], ctx["malefnasvid_heiti"] = code, name
                ctx["malaflokkur"] = ctx["malaflokkur_heiti"] = None
                ctx["lidur"] = ctx["lidur_heiti"] = None
                continue
            if not ctx["lidur"]:
                stats["vidfang_an_lidar"] += 1
                continue
            if not (ctx["malaflokkur"] and ctx["lidur_heiti"] and name):
                stats["an_samhengis"] += 1  # brengluð uppsetning; tengist ekki rétt
                continue
            if not found:
                stats["engar_tolur"] += 1
                continue
            vals = assign_columns(found, cols)
            if vals is None:
                stats["dalkar_rugladir"] += 1
                continue
            key = (ctx["malaflokkur"], ctx["lidur"], code)
            if key in out:
                stats["tvitekid"] += 1
                continue
            out[key] = {**ctx, "vidfang": code, "vidfang_heiti": name,
                        "_vals": [((c[0], c[1]), v) for c, v in zip(cols, vals)]}
            stats["vidfong"] += 1

    sums: dict[tuple, list[float]] = {}
    for (mf, li, _), r in out.items():
        acc = sums.setdefault((mf, li), [0.0] * NCOL)
        for j, (_, v) in enumerate(r["_vals"]):
            acc[j] += v
    for key, lv in lidir.items():
        if key in sums and any(abs(a - b) > 0.25 for a, b in zip(lv, sums[key])):
            stats["lidur_stemmir_ekki"] += 1
            if DEBUG:
                print("     ≠", key, lv, [round(x, 1) for x in sums[key]], file=sys.stderr)
    return list(out.values()), stats


def unify_truncated(rows: list[dict], group: tuple[str, ...], field: str) -> int:
    """Samræma heiti sem pdftotext styttir (t.d. „Rammaáætlanir ESB um menntun,
    rannsóknir og“) við fulla heitið úr öðru skjali innan sama hóps.

    Heiti (≥ MIN_PREFIX stafir) sem er upphaf lengra heitis í hópnum fær lengsta
    heitið. Skilar fjölda breyttra heita.
    """
    names: dict[tuple, set[str]] = {}
    for r in rows:
        names.setdefault(tuple(r[g] for g in group), set()).add(r[field])
    mapping: dict[tuple, str] = {}
    for gkey, ns in names.items():
        for n in ns:
            if len(n) < MIN_PREFIX:
                continue
            longer = [m for m in ns if m != n and m.startswith(n)]
            if longer:
                mapping[gkey + (n,)] = max(longer, key=len)
    for r in rows:
        full = mapping.get(tuple(r[g] for g in group) + (r[field],))
        if full:
            r[field] = full
    return len(mapping)


def link_lidir(rows: list[dict]) -> int:
    """Gefa hverjum lið varanlegan lykil (`lykill`) þvert á ár.

    Liðanúmer breytast við tilfærslur milli ráðuneyta (02-236 → 17-550
    Rannsóknasjóður) og heiti breytast þótt númerið haldist (09-210
    Ríkisskattstjóri → Skatturinn). Liðir eru því tengdir innan málaflokks ef
    þeir deila heiti eða númeri (union-find). Lykillinn er „málaflokkur|heiti“
    úr nýjasta skjali hópsins. Skilar fjölda hópa með fleiri en eitt heiti.
    """
    parent: dict[tuple, tuple] = {}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for r in rows:
        a, b = find(("N", r["malaflokkur"], r["lidur_heiti"])), find(("C", r["malaflokkur"], r["lidur"]))
        if a != b:
            parent[a] = b

    newest: dict[tuple, tuple] = {}
    names: dict[tuple, set] = {}
    for r in rows:
        g = find(("N", r["malaflokkur"], r["lidur_heiti"]))
        rank = (r["skjal_ar"], r["utgafa"] == "fjarlog")
        if g not in newest or rank > newest[g][0]:
            newest[g] = (rank, f"{r['malaflokkur']}|{r['lidur_heiti']}")
        names.setdefault(g, set()).add(r["lidur_heiti"])
    for r in rows:
        r["lykill"] = newest[find(("N", r["malaflokkur"], r["lidur_heiti"]))][1]
    return sum(1 for ns in names.values() if len(ns) > 1)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ar", type=int, nargs="*", help="Aðeins þessi skjalaár (til prófunar; skrifar ekki úttak)")
    ap.add_argument("--debug", action="store_true", help="Sýna liði þar sem summa viðfanga stemmir ekki")
    args = ap.parse_args()
    global DEBUG
    DEBUG = args.debug

    with HEIMILDIR.open(encoding="utf-8") as f:
        heimildir = list(csv.DictReader(f))

    rows: list[dict] = []
    for h in heimildir:
        if args.ar and int(h["ar"]) not in args.ar:
            continue
        try:
            text = fetch_pdf_text(h["slod"])
        except Exception as exc:  # noqa: BLE001 — eitt skjal má ekki stöðva hin
            print(f"⚠ {h['skjal']}: {exc}", file=sys.stderr)
            continue
        recs, stats = parse_doc(text)
        msg = ", ".join(f"{k}={v}" for k, v in sorted(stats.items()))
        print(f"  {h['skjal']}: {msg}", file=sys.stderr)
        if len(recs) < MIN_VIDFONG:
            print(f"⚠ {h['skjal']}: aðeins {len(recs)} viðföng lesin; skjalinu sleppt "
                  f"(uppsetning PDF les ekki rétt)", file=sys.stderr)
            continue
        for r in recs:
            for (dalkur, ar), upphaed in r.pop("_vals"):
                rows.append({"skjal_ar": int(h["ar"]), "utgafa": h["utgafa"], "skjal": h["skjal"],
                             "dalkur": dalkur, "ar": ar, **r, "upphaed": upphaed})

    n_lid = unify_truncated(rows, ("malaflokkur",), "lidur_heiti")
    n_vid = unify_truncated(rows, ("malaflokkur", "lidur_heiti"), "vidfang_heiti")
    print(f"  stytt heiti samræmd: {n_lid} liðir, {n_vid} viðföng", file=sys.stderr)
    print(f"  liðir með breytt heiti tengdir: {link_lidir(rows)}", file=sys.stderr)

    if args.ar:
        print(f"==> {len(rows)} línur (ekki skrifað)", file=sys.stderr)
        return

    con = duckdb.connect()
    con.execute("""CREATE TABLE f (skjal_ar INT, utgafa VARCHAR, skjal VARCHAR, dalkur VARCHAR, ar INT,
                   malefnasvid VARCHAR, malefnasvid_heiti VARCHAR, malaflokkur VARCHAR,
                   malaflokkur_heiti VARCHAR, lidur VARCHAR, lidur_heiti VARCHAR,
                   vidfang VARCHAR, vidfang_heiti VARCHAR, upphaed DOUBLE, lykill VARCHAR)""")
    cols = ["skjal_ar", "utgafa", "skjal", "dalkur", "ar", "malefnasvid", "malefnasvid_heiti",
            "malaflokkur", "malaflokkur_heiti", "lidur", "lidur_heiti", "vidfang", "vidfang_heiti", "upphaed", "lykill"]
    con.executemany(f"INSERT INTO f VALUES ({','.join('?' * len(cols))})",
                    [[r[c] for c in cols] for r in rows])
    con.execute(f"COPY (SELECT * FROM f ORDER BY skjal_ar, utgafa, lidur, vidfang, ar) "
                f"TO '{OUT}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    print(f"==> {len(rows)} línur í {OUT}", file=sys.stderr)


if __name__ == "__main__":
    main()
