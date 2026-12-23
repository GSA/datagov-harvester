"""Compare baseline and rebuilt location datasets for GSA #5111."""

import argparse
import csv
import hashlib
import json
import sqlite3
import tempfile
from collections import Counter
from pathlib import Path

csv.field_size_limit(2147483647)

FIELDS = ["name", "type", "display_name", "type_order"]


def geometry_hash(value):
    return hashlib.sha256(value.encode("ascii")).hexdigest()


def compare(original, rebuilt, output):
    output.mkdir(parents=True, exist_ok=True)
    reports = {
        name: output / f"locations_{name}.csv"
        for name in ("added", "removed", "changed")
    }

    with tempfile.TemporaryDirectory() as tmp:
        conn = sqlite3.connect(str(Path(tmp) / "comparison.sqlite"))
        conn.execute("""
            CREATE TABLE baseline (
                id TEXT PRIMARY KEY,
                name TEXT,
                type TEXT,
                display_name TEXT,
                type_order TEXT,
                geom_hash TEXT,
                seen INTEGER DEFAULT 0
            )
        """)

        with original.open(encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                conn.execute(
                    """INSERT INTO baseline
                       (id, name, type, display_name,
                        type_order, geom_hash)
                       VALUES (?, ?, ?, ?, ?, ?)""",
                    (
                        row["id"],
                        *(row[key] for key in FIELDS),
                        geometry_hash(row["the_geom"]),
                    ),
                )

        conn.commit()

        counts = Counter()

        with (
            rebuilt.open(encoding="utf-8-sig", newline="") as source,
            reports["added"].open("w", encoding="utf-8", newline="") as added_file,
            reports["changed"].open("w", encoding="utf-8", newline="") as changed_file,
        ):
            added = csv.DictWriter(added_file, fieldnames=["id", *FIELDS])
            changed = csv.DictWriter(
                changed_file,
                fieldnames=[
                    "id",
                    "type",
                    "old_name",
                    "new_name",
                    "metadata_changed",
                    "geometry_changed",
                ],
            )

            added.writeheader()
            changed.writeheader()

            for row in csv.DictReader(source):
                old = conn.execute(
                    """SELECT name, type, display_name,
                              type_order, geom_hash, seen
                       FROM baseline WHERE id = ?""",
                    (row["id"],),
                ).fetchone()

                if old is None:
                    added.writerow(
                        {
                            "id": row["id"],
                            **{key: row[key] for key in FIELDS},
                        }
                    )
                    counts["added"] += 1
                    continue

                if old[5]:
                    raise ValueError(f"Duplicate rebuilt ID: {row['id']}")

                conn.execute(
                    "UPDATE baseline SET seen = 1 WHERE id = ?",
                    (row["id"],),
                )

                metadata_changed = tuple(row[key] for key in FIELDS) != old[:4]
                geom_changed = geometry_hash(row["the_geom"]) != old[4]

                if metadata_changed or geom_changed:
                    changed.writerow(
                        {
                            "id": row["id"],
                            "type": row["type"],
                            "old_name": old[0],
                            "new_name": row["name"],
                            "metadata_changed": metadata_changed,
                            "geometry_changed": geom_changed,
                        }
                    )
                    counts["changed"] += 1
                    if geom_changed:
                        counts["geometry_changed"] += 1
                    if metadata_changed:
                        counts["metadata_changed"] += 1
                else:
                    counts["unchanged"] += 1

        with reports["removed"].open("w", encoding="utf-8", newline="") as removed_file:
            removed = csv.writer(removed_file)
            removed.writerow(["id", *FIELDS])

            for row in conn.execute("""SELECT id, name, type, display_name, type_order
                   FROM baseline WHERE seen = 0 ORDER BY id"""):
                removed.writerow(row)
                counts["removed"] += 1

        conn.close()

    summary = dict(counts)
    (output / "difference_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n",
        encoding="utf-8",
    )

    print("\nDIFFERENCE SUMMARY")
    for name in (
        "added",
        "removed",
        "changed",
        "unchanged",
        "geometry_changed",
        "metadata_changed",
    ):
        print(f"{name}: {counts[name]}")

    print("Reports:", output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("original", type=Path)
    parser.add_argument("rebuilt", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    compare(args.original, args.rebuilt, args.output)
