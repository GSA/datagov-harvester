"""Load a complete locations CSV into PostgreSQL/PostGIS."""

import argparse
import csv
import os
from pathlib import Path

csv.field_size_limit(2147483647)

EXPECTED_FIELDS = {
    "id",
    "name",
    "type",
    "display_name",
    "type_order",
    "the_geom",
}


def load(csv_path, apply, expected_database, expected_count=63730):
    import psycopg

    url = os.environ.get("LOCATIONS_DATABASE_URL")
    if not url:
        raise ValueError("LOCATIONS_DATABASE_URL is not configured")

    with psycopg.connect(url) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            database = cur.fetchone()[0]
            print("Connected database:", database, flush=True)

            if apply and database != expected_database:
                raise ValueError("Database name does not match")

            cur.execute("SELECT PostGIS_Version()")
            print("PostGIS:", cur.fetchone()[0])

            cur.execute("""
                CREATE TEMP TABLE locations_stage (
                    id VARCHAR(36) PRIMARY KEY,
                    name TEXT,
                    type TEXT,
                    display_name TEXT,
                    type_order INTEGER,
                    geom_hex TEXT NOT NULL
                ) ON COMMIT DROP
                """)

            count = 0

            with csv_path.open(encoding="utf-8-sig", newline="") as source:
                reader = csv.DictReader(source)

                if set(reader.fieldnames or []) != EXPECTED_FIELDS:
                    raise ValueError("Unexpected CSV columns")

                with cur.copy("""
                    COPY locations_stage
                    (id, name, type, display_name,
                     type_order, geom_hex)
                    FROM STDIN
                    """) as copy:
                    for row in reader:
                        copy.write_row(
                            (
                                row["id"],
                                row["name"],
                                row["type"],
                                row["display_name"],
                                int(row["type_order"]),
                                row["the_geom"],
                            )
                        )
                        count += 1

                        if count % 10000 == 0:
                            print(
                                f"Staged {count} records",
                                flush=True,
                            )

            print("Total staged:", count, flush=True)

            if count != expected_count:
                raise ValueError("Unexpected record count")

            cur.execute("""
                SELECT COUNT(*)
                FROM locations_stage
                WHERE id IS NULL
                   OR name IS NULL
                   OR type IS NULL
                   OR display_name IS NULL
                   OR geom_hex IS NULL
                   OR geom_hex !~ '^[0-9A-Fa-f]+$'
                   OR length(geom_hex) % 2 <> 0
                """)

            if cur.fetchone()[0]:
                raise ValueError("Invalid staged metadata or hex")

            cur.execute("""
                WITH geometries AS (
                    SELECT ST_GeomFromEWKB(
                        decode(geom_hex, 'hex')
                    ) AS geom
                    FROM locations_stage
                )
                SELECT COUNT(*)
                FROM geometries
                WHERE ST_SRID(geom) <> 4326
                   OR GeometryType(geom)
                      NOT IN ('POLYGON', 'MULTIPOLYGON')
                   OR ST_IsEmpty(geom)
                   OR NOT ST_IsValid(geom)
                """)

            invalid = cur.fetchone()[0]
            print("Invalid database geometries:", invalid)

            if invalid:
                raise ValueError("Geometry validation failed")

            if not apply:
                conn.rollback()
                print("DRY RUN PASSED — database unchanged")
                return

            cur.execute("LOCK TABLE public.locations IN " "SHARE ROW EXCLUSIVE MODE")

            cur.execute("DELETE FROM public.locations")

            cur.execute("""
                INSERT INTO public.locations
                (id, name, type, display_name,
                 type_order, the_geom)
                SELECT
                    id,
                    name,
                    type,
                    display_name,
                    type_order,
                    ST_Multi(
                        ST_GeomFromEWKB(
                            decode(geom_hex, 'hex')
                        )
                    )
                FROM locations_stage
                """)

            print("Inserted records:", cur.rowcount)

            cur.execute("SELECT COUNT(*) FROM public.locations")
            final_count = cur.fetchone()[0]

            if final_count != count:
                raise ValueError("Final row count mismatch")

            cur.execute("""
                SELECT COUNT(*)
                FROM public.locations
                WHERE ST_SRID(the_geom) <> 4326
                   OR GeometryType(the_geom) <> 'MULTIPOLYGON'
                """)

            if cur.fetchone()[0]:
                raise ValueError("Loaded geometry verification failed")

            conn.commit()

            print("IMPORT SUCCESSFUL")
            print("Final database records:", final_count)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("csv_file", type=Path)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expected-database", default=None)
    parser.add_argument("--expected-count", type=int, default=63730)
    args = parser.parse_args()

    if args.apply and not args.expected_database:
        parser.error("--expected-database is required with --apply")

    load(
        args.csv_file,
        args.apply,
        args.expected_database,
        args.expected_count,
    )
