#!/usr/bin/env python3
"""Prepare Ríkisreikningur CSV files into a combined Parquet dataset."""
from __future__ import annotations

import argparse
import re
import shutil
import sys
from pathlib import Path

import duckdb

FILE_RE = re.compile(r"Rikisreikningur_gogn_(\d{4})(?:_(\d{2}))?\.csv$")

# Dálkar og tegundir úttaksins (sömu og pandas-útgáfan skilaði; appið reiðir sig á þær).
# CSV er lesið sem texti og varpað hér, svo „02740“ verður 2740 eins og áður.
COLUMNS = [
    ("year", "BIGINT"), ("Timabil", "VARCHAR"),
    ("RaduneytiNumer", "BIGINT"), ("RaduneytiHeiti", "VARCHAR"),
    ("StofnunNumer", "BIGINT"), ("StofnunHeiti", "VARCHAR"),
    ("FjarlagavidfangNumer", "BIGINT"), ("FjarlagavidfangHeiti", "VARCHAR"),
    ("MalefnasvidNumer", "BIGINT"), ("MalefnasvidHeiti", "VARCHAR"),
    ("MalaflokkurNumer", "BIGINT"), ("MalaflokkurHeiti", "VARCHAR"),
    ("MalaflokkurNumerOgHeiti", "VARCHAR"),
    ("TegundL2Numer", "BIGINT"), ("TegundL2Heiti", "VARCHAR"),
    ("TegundL3Numer", "DOUBLE"), ("TegundL3Heiti", "VARCHAR"),
    ("TegundNumer", "BIGINT"), ("TegundHeiti", "VARCHAR"),
    ("amount", "BIGINT"),
]
SOURCE = {"year": "TimabilAr", "amount": "Samtals"}


def parse_file_info(path: Path) -> tuple[int, int | None]:
    match = FILE_RE.match(path.name)
    if not match:
        raise ValueError(f"Unexpected file name format: {path.name}")
    year = int(match.group(1))
    month = int(match.group(2)) if match.group(2) else None
    return year, month


def combine_csvs(input_dir: Path, output_file: Path, memory_limit: str) -> None:
    """Sameina CSV-skrárnar í eina parquet-skrá með DuckDB.

    DuckDB streymir gögnunum og skrifar á disk ef minnið klárast, svo þetta
    keyrir á litlum þjóni (pandas-útgáfan þurfti nokkur GB fyrir ~700 MB af CSV).
    """
    csv_files = sorted(input_dir.glob("Rikisreikningur_gogn_*.csv"))
    if not csv_files:
        raise RuntimeError(f"No input files found in {input_dir}")

    print(f"Reading {len(csv_files)} Ríkisreikningur files...")
    parts = []
    for path in csv_files:
        print(f"  {path.name}")
        year, month = parse_file_info(path)
        months = month if month is not None else 12
        cols = []
        for name, typ in COLUMNS:
            src = SOURCE.get(name, name)
            expr = f'TRY_CAST(NULLIF(TRIM("{src}"), \'\') AS {typ})' if typ != "VARCHAR" else f'"{src}"'
            if name == "year":
                expr = f"COALESCE({expr}, {year})"
            cols.append(f'{expr} AS "{name}"')
        cols += [f"'{path.name}' AS source_file", f"{months}::BIGINT AS coverage_months",
                 f"{'true' if months < 12 else 'false'} AS is_partial_year"]
        parts.append(f"SELECT {', '.join(cols)} FROM read_csv('{path.as_posix()}', header=true, "
                     f"all_varchar=true, encoding='utf-8')")

    output_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = output_file.with_suffix(".parquet.tmp")
    work = output_file.parent / ".rikisreikningur_parts"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir()
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{memory_limit}'")
    con.execute(f"SET temp_directory='{(work / 'spill').as_posix()}'")
    con.execute("SET threads=2")  # hver þráður heldur eigin lesbiðminnum
    # Hver skrá (eitt ár) er röðuð sér og skrifuð í bráðabirgðaskrá; svo eru þær
    # skeyttar saman í skráaröð. Röðun alls í einu sprengdi minnið á litlum þjóni.
    order = ("year, Timabil, RaduneytiNumer, StofnunNumer, FjarlagavidfangNumer, "
             "TegundNumer, source_file")
    part_files = []
    for i, sql in enumerate(parts):
        pf = work / f"{i:03d}.parquet"
        con.execute(f"COPY ({sql} ORDER BY {order}) TO '{pf.as_posix()}' (FORMAT parquet)")
        part_files.append(f"'{pf.as_posix()}'")
    con.execute("SET preserve_insertion_order=true")
    con.execute(f"COPY (SELECT * FROM read_parquet([{', '.join(part_files)}])) "
                f"TO '{tmp.as_posix()}' (FORMAT parquet, COMPRESSION snappy)")
    tmp.replace(output_file)
    shutil.rmtree(work, ignore_errors=True)
    n = con.execute(f"SELECT count(*) FROM '{output_file.as_posix()}'").fetchone()[0]
    print(f"Wrote {output_file} ({n} rows)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare Ríkisreikningur CSV files into Parquet")
    parser.add_argument(
        "--input-dir",
        default="data/rikisreikningur",
        help="Directory containing Rikisreikningur_gogn_*.csv files",
    )
    parser.add_argument(
        "--output",
        default="data/rikisreikningur/processed/rikisreikningur_combined.parquet",
        help="Output Parquet file",
    )
    parser.add_argument(
        "--memory-limit",
        default="1GB",
        help="Hámarksminni DuckDB (t.d. 512MB, 2GB); umfram það er skrifað á disk",
    )
    args = parser.parse_args()

    combine_csvs(Path(args.input_dir), Path(args.output), args.memory_limit)


if __name__ == "__main__":
    main()
