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
import hashlib
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
from rikisfjarmal import CACHE, REF, fetch_pdf_text  # noqa: E402

HEIMILDIR = REF / "fylgirit_heimildir.csv"
OUT = REF / "fylgirit.parquet"

NCOL = 5
DEBUG = False
MIN_VIDFONG = 300  # færri viðföng = skjal sem les ekki rétt
MIN_PREFIX = 20   # styttri heiti eru ekki samræmd (t.d. „Ýmis verkefni“)
DALKAR = {"reikningur": "reikningur", "heimildir": "heimildir", "fjárlög": "fjarlog",
          "frumvarp": "frumvarp", "áætlun": "aaetlun"}

# Tölur í töflunni hafa alltaf einn aukastaf; blaðsíðutal (heiltala) passar ekki.
# Neikvæð gildi eru ýmist „-7,8“ eða „(7,8)“ (frumvarp 2024).
VAL_RE = re.compile(r"(?<![\d.,])(?:-?\d{1,3}(?:\.\d{3})*,\d|\(\d{1,3}(?:\.\d{3})*,\d\))(?![\d,])")
CODE_RE = re.compile(r"^\s*(?P<code>\d{2}-\d{3}|\d{2}\.\d{2}|\d{3}|\d{2})\s+(?P<rest>\S.*)$")
# Í Stjórnartíðindum (fjárlög 2022) stendur „Nr. 24“ aftast á ártalalínunni.
YEARS_PAT = r"(?:m\.kr\.\s+|^\s*)((?:(?:19|20)\d\d\S*\s*){%d})\s*(?:Nr\.\s*\d+\s*)?$"
YEARS_RE = re.compile(YEARS_PAT % NCOL)
# Í Stjórnartíðindum (fjárlög 2022) vantar áætlunardálkana á stöku síðu: 3–5 dálkar leyfðir.
YEARS_N_RE = {n: re.compile(YEARS_PAT % n) for n in range(3, NCOL + 1)}


def fetch_raw_text(url: str) -> str:
    """Sama skjal og fetch_pdf_text, lesið með `pdftotext -raw` (skyndiminni *.raw.txt)."""
    fetch_pdf_text(url)  # tryggir að PDF sé til
    key = hashlib.sha1(url.encode()).hexdigest()[:16]
    pdf, txt = CACHE / f"{key}.pdf", CACHE / f"{key}.raw.txt"
    if not txt.exists():
        subprocess.run(["pdftotext", "-raw", str(pdf), str(txt)], check=True, stderr=subprocess.DEVNULL)
    return txt.read_text(encoding="utf-8", errors="replace")


BBOX_WORD = re.compile(r'<word xMin="([\d.]+)" yMin="([\d.]+)" xMax="([\d.]+)" yMax="([\d.]+)">([^<]*)</word>')


def rotated_page_text(pdf: Path, pageno: int) -> str | None:
    """Endurbyggja síðu sem er á hlið (t.d. fyrsta síða yfirlitsins í fjárlögum 2022)
    úr hnitum orða, svo page_records_layout geti lesið hana.

    Línur töflunnar eru raðir orða með sama x; lesið er í átt að lækkandi y. Á slíkri
    síðu getur önnur tafla legið undir með öðru línubili; aðeins línur sem fylgja
    línubili töflunnar frá ártalalínunni eru teknar með."""
    import html
    out = subprocess.run(["pdftotext", "-f", str(pageno), "-l", str(pageno), "-bbox", str(pdf), "-"],
                         capture_output=True, text=True, check=True).stdout
    m = re.search(r'<page width="([\d.]+)" height="([\d.]+)"', out)
    if not m:
        return None
    height = float(m.group(2))
    # Punktalína sem hangir aftan við síðasta orð heitis er klippt af
    words = [(float(a), float(b), float(c), float(d), re.sub(r"\.{2,}.*$", "", html.unescape(t)))
             for a, b, c, d, t in BBOX_WORD.findall(out) if not re.fullmatch(r"[.…]+", t)]
    if not words or sum(1 for w in words if (w[3] - w[1]) > (w[2] - w[0])) < 0.8 * len(words):
        return None  # ekki á hlið
    # Brot úr titli („og“, „ráðuneytum“) liggja stundum inni í talnadálkunum og
    # kljúfa línur: orð sem eru hvorki tölur né dálkaheiti og liggja alfarið í
    # talnasvæðinu eru felld brott.
    nums = [w for w in words if VAL_RE.fullmatch(w[4])]
    if nums:
        val_top = sorted(w[3] for w in nums)[int(0.98 * (len(nums) - 1))]
        words = [w for w in words if VAL_RE.fullmatch(w[4]) or w[3] > val_top
                 or w[4].lower() in DALKAR or re.fullmatch(r"(?:19|20)\d\d\D?|m\.kr\.", w[4])]
    rows: list[list] = []  # [x, [orð]]
    for w in sorted(words):
        if rows and w[0] - rows[-1][0] < 1.5:
            rows[-1][1].append(w)
        else:
            rows.append([w[0], [w]])
    start = next((i for i, (_, ws) in enumerate(rows) if any(w[4] == "m.kr." for w in ws)
                  and sum(1 for w in ws if re.fullmatch(r"(?:19|20)\d\d\D?", w[4])) >= 3), None)
    if start is None:
        return None
    # Línan með dálkaheitunum er næst á undan ártalalínunni
    keep = [i for i in range(start - 1, -1, -1) if any(w[4] == "Reikningur" for w in rows[i][1])][:1] + [start]
    x, pitch = rows[start][0], 13.0
    for i in range(start + 1, len(rows)):
        d = rows[i][0] - x
        n = round(d / pitch)  # auð lína = stökk um tvö línubil
        if 1 <= n <= 3 and abs(d - n * pitch) <= 0.7 * n:
            keep.append(i)
            x = rows[i][0]
        elif d > 3.5 * pitch:
            break
    lines = []
    for i in keep:
        line = ""
        for w in sorted(rows[i][1], key=lambda w: -w[3]):
            end = int((height - w[1]) / 3)
            pos = max(end - len(w[4]), len(line) + 1 if line else 0)
            line = line.ljust(pos) + w[4]
        lines.append(line)
    return "\n".join(lines)


def fix_rotated_pages(url: str, text: str) -> str:
    """Skipta út síðum á hlið (sem -layout ruglar) fyrir endurbyggðan texta."""
    pages = text.split("\f")
    pdf = CACHE / f"{hashlib.sha1(url.encode()).hexdigest()[:16]}.pdf"
    for i, page in enumerate(pages):
        if re.search(r"Reikningur\s+Fjárlög", page) and not page_header(page.splitlines()):
            new = rotated_page_text(pdf, i + 1)
            if new and page_header(new.splitlines()):
                pages[i] = new
    return "\f".join(pages)


def merge_copies(prim: list[dict], sec: list[dict], headings: dict) -> tuple[list[dict], int]:
    """Lagfæra aðaleintakið (raw) með hinu eintakinu: liðir sem vantar í málaflokk,
    eða lenda undir röngum málaflokki, eru teknir úr hinu eintakinu ef það lætur
    málaflokka stemma við eigin samtölulínu skjalsins (fleiri málaflokkar stemma
    eftir en áður). Skilar (viðföng, fjöldi lagfærðra liða)."""
    def groups(rows):
        g: dict[tuple, list[dict]] = {}
        for r in rows:
            g.setdefault((r["malaflokkur"], r["lidur"]), []).append(r)
        return g

    def sig(rs):
        return tuple(sorted((r["vidfang"], tuple(round(v, 1) for _, v in r["_vals"])) for r in rs))

    def n_bad(g, mfs):
        tot: dict[str, list[float]] = {}
        for (mf, _), rs in g.items():
            acc = tot.setdefault(mf, [0.0] * NCOL)
            for r in rs:
                for j, (_, v) in enumerate(r["_vals"]):
                    acc[j] += v
        return sum(1 for mf in mfs if mf in headings
                   and any(abs(a - b) > 0.25 for a, b in zip(headings[mf], tot.get(mf, [0.0] * NCOL))))

    gp, gs = groups(prim), groups(sec)
    fixed = 0
    for mf in sorted({k[0] for k in gs}):
        cand = [k for k in gs if k[0] == mf and k not in gp]
        if not cand:
            continue
        for moves in (True, False):  # fyrst með tilfærslum, svo aðeins liðir sem vantar alveg
            new = dict(gp)
            touched = {mf}
            used = 0
            for k in cand:
                s = sig(gs[k])
                # Sami liður með sömu gildi undir öðrum málaflokki í aðaleintakinu
                other = [o for o in new if o[1] == k[1] and o[0] != mf and sig(new[o]) == s]
                if other and not moves:
                    continue
                for o in other:
                    touched.add(o[0])
                    del new[o]
                new[k] = gs[k]
                used += 1
            if used and n_bad(new, touched) < n_bad(gp, touched):
                gp = new
                fixed += used
                break
    return [r for rs in gp.values() for r in rs], fixed


def parse_best(url: str) -> tuple[list[dict], Counter, str]:
    """Lesa skjal bæði með -layout og -raw og nota þá útgáfu sem les fleiri viðföng
    án fleiri liða sem stemma ekki við summu viðfanga. -layout ræður nema -raw sé
    greinilega betri (>5% fleiri viðföng), því -raw ræður ekki við auð núll eldri skjala."""
    lay, ls = parse_doc(fix_rotated_pages(url, fetch_pdf_text(url)))
    try:
        text = fetch_raw_text(url)
        # Síður með tvö eintök (falinn texti): reynt bæði og það valið sem stemmir best
        # (fæstir liðir sem stemma ekki við summu viðfanga, fæst tvítekin viðföng).
        tries = []
        for seg in ("A", "B"):
            hd: dict = {}
            tries.append((*parse_doc(text, raw=True, raw_seg=seg, headings=hd), seg, hd))
    except Exception:  # noqa: BLE001
        return lay, ls, "layout"
    tries.sort(key=lambda t: (t[1]["lidur_stemmir_ekki"] + t[1]["tvitekid"], -len(t[0])))
    (raw, rs, seg, hd), (raw2, _, _, hd2) = tries
    if len(raw) > 1.05 * len(lay) and rs["lidur_stemmir_ekki"] <= max(ls["lidur_stemmir_ekki"], 3):
        raw, n = merge_copies(raw, raw2, {**hd2, **hd})
        if n:
            rs["lagad_ur_hinu_eintakinu"] = n
        return raw, rs, f"raw-{seg}"
    return lay, ls, "layout"


def parse_val(s: str) -> float:
    if s.startswith("(") and s.endswith(")"):
        return -parse_val(s[1:-1])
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
        words = [w for w in line.split() if not w.isdigit() and w != "Nr."]  # blaðsíðutal/„Nr. 24“
        labels = [DALKAR.get(w.lower()) for w in words]
        if 3 <= len(words) <= NCOL and all(labels):
            for nxt in lines[i + 1:i + 3]:
                m = YEARS_N_RE[len(words)].search(nxt)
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


def page_records_layout(page: str):
    """Síða úr `pdftotext -layout`: dálkar eftir staðsetningu (hægri brún)."""
    lines = page.splitlines()
    cols = page_header(lines)
    if not cols:
        return None
    # Safna færslum: lína sem byrjar á kóða + framhaldslínur (langt heiti).
    # Hver færsla: [kóði, texti, [(hægri brún, gildi), ...]]
    records: list[list] = []
    for line in lines:
        m = CODE_RE.match(line)
        vals = [(v.end(), parse_val(v.group())) for v in VAL_RE.finditer(line)]
        if m and not any(r.search(line) for r in YEARS_N_RE.values()):
            cut = vals and min(v.start() for v in VAL_RE.finditer(line))
            records.append([m["code"], (line[m.start("rest"):cut] if vals else m["rest"]), vals])
        elif records and line.strip() and not records[-1][2]:
            # Heiti sem nær yfir fleiri en eina línu; tölurnar koma síðar.
            cut = vals and min(v.start() for v in VAL_RE.finditer(line))
            records[-1][1] += " " + (line[:cut] if vals else line).strip()
            records[-1][2] = vals
    return data_columns(records, cols), records


RAW_HEAD_RE = re.compile(r"(Reikningur|Heimildir|Fjárlög|Frumvarp|Áætlun)\s+((?:19|20)\d\d)\S*")
RAW_VAL = r"(?:-?\d{1,3}(?:\.\d{3})*,\d|\(\d{1,3}(?:\.\d{3})*,\d\)|-)"
RAW_VALS_RE = re.compile(r"^\s*(%s(?:\s+%s){%d})\s*$" % (RAW_VAL, RAW_VAL, NCOL - 1))
RAW_TAIL_RE = re.compile(r"(?<![\d.,])(%s(?:\s+%s){%d})\s*$" % (RAW_VAL, RAW_VAL, NCOL - 1))
DOTS_RE = re.compile(r"^[\s.…]*$")
RAW_GAP_RE = re.compile(r"\s*\d?\s*")  # bil milli dálkaheita, e.t.v. neðanmálsmerki („2021 2“)


def page_records_raw(page: str, seg: str = "A"):
    """Síða úr `pdftotext -raw`: kóðalína (+ framhald heitis), síðan lína með
    nákvæmlega fimm gildum („-“ = núll), eða gildin aftast á kóðalínunni.
    Dálkur er sæti gildis í línunni.

    Í sumum skjölum (frumvörp 2024 og 2025) er hver lína teiknuð tvisvar (falinn
    texti) og á sumum síðum kemur allt efnið tvisvar, hvort með sínum haus. Þá er
    aðeins annað eintakið lesið (`seg` = "A" eða "B"); parse_best velur það sem
    stemmir betur."""
    heads = list(RAW_HEAD_RE.finditer(page))
    starts = [i for i in range(len(heads) - NCOL + 1)
              if all(RAW_GAP_RE.fullmatch(page[heads[k].end():heads[k + 1].start()])
                     for k in range(i, i + NCOL - 1))]
    if not starts:
        return None
    head = heads[starts[0]:starts[0] + NCOL]
    labels = [(DALKAR[h.group(1).lower()], int(h.group(2))) for h in head]
    cols = [(lab, ar, j) for j, (lab, ar) in enumerate(labels)]
    # Annar haus á sömu síðu = síðan endurtekin (falinn texti): aðeins eitt eintak lesið.
    if len(starts) > 1:
        h2 = heads[starts[1]:starts[1] + NCOL]
        seg_a, seg_b = page[head[-1].end():h2[0].start()], page[h2[-1].end():]
        lines = (seg_b if seg == "B" else seg_a).splitlines()
    else:
        lines = page[head[-1].end():].splitlines()
    records: list[list] = []
    for line in lines:
        mv = RAW_VALS_RE.match(line)
        if mv:
            if records and not records[-1][2]:
                records[-1][2] = [(j, 0.0 if t == "-" else parse_val(t))
                                  for j, t in enumerate(mv.group(1).split())]
            continue
        # Gildin geta líka staðið aftast á kóðalínunni (eða framhaldslínu heitis)
        tail = RAW_TAIL_RE.search(line)
        vals = ([(j, 0.0 if t == "-" else parse_val(t)) for j, t in enumerate(tail.group(1).split())]
                if tail else [])
        body = (line[:tail.start()] if tail else line).lstrip(" .…")  # punktalína fyrri línu
        m = CODE_RE.match(body)
        if m and not RAW_HEAD_RE.match(line.strip()):
            records.append([m["code"], m["rest"], vals])
        elif records and not records[-1][2] and not DOTS_RE.match(body):
            records[-1][1] += " " + body.strip()
            records[-1][2] = vals
        elif records and not records[-1][2] and vals:
            records[-1][2] = vals
    return cols, records


def parse_doc(text: str, raw: bool = False, raw_seg: str = "A",
              headings: dict | None = None) -> tuple[list[dict], Counter]:
    """Allar viðfangalínur fjölárayfirlitsins í einu skjali. Sé `headings` gefið
    er samtala hverrar málaflokkslínu skráð þar ({málaflokkur: [5 gildi]})."""
    stats: Counter = Counter()
    out: dict[tuple, dict] = {}
    lidir: dict[tuple, list[float]] = {}  # liðarlínur, til að sannreyna summu viðfanga
    seen_lidir: dict[tuple, str] = {}  # (liður, gildi, 1. viðfang) -> málaflokkur; raw-hamur
    pending = None  # liður sem bíður eftir fyrsta viðfangi sínu (endurtekningarathugun)
    ctx = {"malefnasvid": None, "malefnasvid_heiti": None,
           "malaflokkur": None, "malaflokkur_heiti": None,
           "lidur": None, "lidur_heiti": None}

    for page in text.split("\f"):
        res = page_records_raw(page, raw_seg) if raw else page_records_layout(page)
        if not res:
            if re.search(r"Reikningur.*(Fjárlög|Frumvarp)", page) and CODE_RE.search(page):
                stats["sidur_an_hauss"] += 1
            continue
        stats["sidur"] += 1
        cols, records = res
        for code, rest, found in records:
            name = clean_name(rest)
            # Yfirlínur uppfæra samhengið þótt tölurnar hafi ekki lesist.
            if "-" in code:
                ctx["lidur"], ctx["lidur_heiti"] = code, name
                stats["lidir"] += 1
                lv = assign_columns(found, cols) if found else None
                pending = None
                if raw and lv is not None and sum(1 for v in lv if v) >= 2:
                    # Hulinn texti í raw-ham: sami liður með sömu gildi og sama fyrsta
                    # viðfang aftur (oft undir röngum málaflokki) er endurtekning; liðnum
                    # og viðföngum hans sleppt. Fyrsta viðfangið er borið saman því
                    # varasjóðir (xx-998) geta haft sömu tölur í tveimur málaflokkum.
                    pending = (code, tuple(lv), ctx["malaflokkur"])
                if lv is not None:
                    lidir.setdefault((ctx["malaflokkur"], code), lv)
                continue
            if "." in code:
                ctx["malaflokkur"], ctx["malaflokkur_heiti"] = code, name
                ctx["lidur"] = ctx["lidur_heiti"] = None
                if headings is not None and found:
                    hv = assign_columns(found, cols)
                    if hv is not None:
                        headings.setdefault(code, hv)
                continue
            if len(code) == 2:
                ctx["malefnasvid"], ctx["malefnasvid_heiti"] = code, name
                ctx["malaflokkur"] = ctx["malaflokkur_heiti"] = None
                ctx["lidur"] = ctx["lidur_heiti"] = None
                continue
            if not ctx["lidur"]:
                stats["vidfang_an_lidar"] += 1
                continue
            if pending:
                sig, mf = (pending[0], pending[1], code), pending[2]
                pending = None
                if sig in seen_lidir and seen_lidir[sig] != mf:
                    stats["endurtekinn_lidur"] += 1
                    ctx["lidur"] = ctx["lidur_heiti"] = None
                    continue
                seen_lidir.setdefault(sig, mf)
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
    þeir deila heiti eða númeri, eða heiti eru eins nema greinirinn (union-find).
    Lykillinn er „málaflokkur|heiti“ úr nýjasta skjali hópsins. Skilar fjölda hópa með fleiri en eitt heiti.
    """
    parent: dict[tuple, tuple] = {}

    def find(x):
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(x, y):
        a, b = find(x), find(y)
        if a != b:
            parent[a] = b

    for r in rows:
        union(("N", r["malaflokkur"], r["lidur_heiti"]), ("C", r["malaflokkur"], r["lidur"]))
    # Heiti sem eru eins nema greinirinn (Hugverkastofa/Hugverkastofan,
    # Hafrannsóknastofnun/Hafrannsóknastofnunin) eru sami liður.
    heiti = {(r["malaflokkur"], r["lidur_heiti"]) for r in rows}
    for mf, h in heiti:
        for suf in ("inn", "in", "ið", "n"):
            if h.endswith(suf) and (mf, h[:-len(suf)]) in heiti:
                union(("N", mf, h), ("N", mf, h[:-len(suf)]))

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
            recs, stats, mode = parse_best(h["slod"])
        except Exception as exc:  # noqa: BLE001 — eitt skjal má ekki stöðva hin
            print(f"⚠ {h['skjal']}: {exc}", file=sys.stderr)
            continue
        msg = ", ".join(f"{k}={v}" for k, v in sorted(stats.items()))
        print(f"  {h['skjal']} [{mode}]: {msg}", file=sys.stderr)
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
