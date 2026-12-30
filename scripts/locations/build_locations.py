"""Build a complete locations release from five standalone CSV sources."""

import argparse
import csv
import gzip
import hashlib
import json
from collections import Counter
from pathlib import Path

from shapely import wkb

FIELDS = ["name", "type", "display_name", "the_geom", "type_order", "id"]
LOOKUP_FIELDS = ["id", "name", "display_name", "type", "type_order"]

CONFIG_PATH = Path(__file__).parent / "release" / "build_config.json"
CONFIG = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
SOURCES = [
    (source["name"], source["file"], source["count"]) for source in CONFIG["sources"]
]
EXPECTED_TOTAL = CONFIG["expected_total"]

csv.field_size_limit(2147483647)


def checksum(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def build(source_dir, output_dir):
    output_dir.mkdir(parents=True, exist_ok=True)

    final_csv = output_dir / "locations_final.csv"
    lookup_csv = output_dir / "locations_lookup.csv"
    provenance_csv = output_dir / "locations_provenance.csv"
    manifest_json = output_dir / "build_manifest.json"

    for path in (final_csv, lookup_csv, provenance_csv, manifest_json):
        if path.exists():
            raise FileExistsError(f"Refusing to overwrite: {path}")

    ids = set()
    counts = Counter()

    with (
        final_csv.open("w", newline="", encoding="utf-8") as final_file,
        lookup_csv.open("w", newline="", encoding="utf-8") as lookup_file,
        provenance_csv.open("w", newline="", encoding="utf-8") as prov_file,
    ):
        final_writer = csv.DictWriter(final_file, fieldnames=FIELDS)
        lookup_writer = csv.DictWriter(lookup_file, fieldnames=LOOKUP_FIELDS)
        provenance_writer = csv.DictWriter(
            prov_file,
            fieldnames=["id", "name", "type", "geometry_source"],
        )

        final_writer.writeheader()
        lookup_writer.writeheader()
        provenance_writer.writeheader()

        for source_name, filename, expected_count in SOURCES:
            inputs = (
                source_dir / "sources"
                if (source_dir / "sources").is_dir()
                else source_dir
            )
            path = inputs / filename
            if not path.is_file():
                raise FileNotFoundError(path)

            with gzip.open(path, "rt", encoding="utf-8-sig", newline="") as f:
                reader = csv.DictReader(f)

                if reader.fieldnames != FIELDS:
                    raise ValueError(f"Unexpected columns in {filename}")

                for row in reader:
                    record_id = row["id"]

                    if not record_id or record_id in ids:
                        raise ValueError(f"Missing/duplicate ID: {record_id}")

                    if not row["the_geom"]:
                        raise ValueError(f"Missing geometry: {record_id}")

                    ids.add(record_id)
                    counts[source_name] += 1

                    # Store a bounding box for geographic lookups.
                    # The original polygon remains in the source CSV.
                    geometry = wkb.loads(bytes.fromhex(row["the_geom"]))
                    if geometry.is_empty or not geometry.is_valid:
                        raise ValueError(f"Invalid source geometry: {row['id']}")
                    row = dict(row)
                    row["the_geom"] = wkb.dumps(geometry.envelope, hex=True, srid=4326)
                    final_writer.writerow(row)
                    lookup_writer.writerow(
                        {field: row[field] for field in LOOKUP_FIELDS}
                    )
                    provenance_writer.writerow(
                        {
                            "id": record_id,
                            "name": row["name"],
                            "type": row["type"],
                            "geometry_source": source_name,
                        }
                    )

            if counts[source_name] != expected_count:
                raise ValueError(
                    f"{source_name}: expected {expected_count}, "
                    f"found {counts[source_name]}"
                )

            print(f"Loaded {source_name}: {counts[source_name]}", flush=True)

    total = sum(counts.values())
    if total != EXPECTED_TOTAL:
        raise ValueError(f"Unexpected final count: {total}")

    manifest = {
        "status": "candidate - pending geographic review",
        "release_version": CONFIG["version"],
        "total_records": total,
        "counts_by_source": dict(counts),
        "outputs": {
            name: checksum(path)
            for name, path in {
                "locations_final.csv": final_csv,
                "locations_lookup.csv": lookup_csv,
                "locations_provenance.csv": provenance_csv,
            }.items()
        },
    }

    manifest_json.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    print("\nBUILD COMPLETE")
    print("Final records:", total)
    print("Output folder:", output_dir)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source_dir", type=Path)
    parser.add_argument("output_dir", type=Path)
    args = parser.parse_args()
    build(args.source_dir, args.output_dir)
