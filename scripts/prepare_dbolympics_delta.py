"""Prepare the full dbOlympics 2025-Q4 snapshot as Delta tables; does not register a catalog."""

import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", required=True, help="Generated local/mounted Parquet root.")
    parser.add_argument("--output-uri", required=True, help="Delta root, e.g. s3://bucket/dbolympics/sf1000.")
    parser.add_argument(
        "--manifest", type=Path, required=True, help="Local output file listing tables and their locations."
    )
    parser.add_argument("--overwrite", action="store_true", help="Replace existing Delta tables.")
    parser.add_argument("--tables", nargs="+", help="Optional canonical table subset; default: all 251.")
    args = parser.parse_args()
    from lakebench.datagen import prepare_delta_tables

    args.manifest.parent.mkdir(parents=True, exist_ok=True)
    report = prepare_delta_tables(args.input_dir, args.output_uri, table_list=args.tables, overwrite=args.overwrite)
    args.manifest.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Prepared {len(report['tables'])} Delta tables. Register these locations in your catalog: {args.manifest}")


if __name__ == "__main__":
    main()
