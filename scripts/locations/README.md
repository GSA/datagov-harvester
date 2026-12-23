# Locations Dataset Update

Related issue: https://github.com/GSA/data.gov/issues/5111

## Objective

Research and prepare an updated locations dataset for Data.gov
spatial metadata translation.

## Existing CSV format

name,type,display_name,the_geom,type_order,id

The existing geometry is represented as hexadecimal WKB/EWKB.

## Proposed approach

1. Evaluate newer geographic datasets, prioritizing polygon boundaries.
2. Preserve compatibility with the existing location lookup.
3. Convert source geometries into the required format.
4. Validate location names, geometry, and duplicate records.
5. Load validated records using a separate database import process.

## Status

The candidate dataset and reproducible build are complete.
The full dataset was imported and verified successfully in a local
PostgreSQL/PostGIS 3.4 database. No GSA development or production
database changes have been made. Geographic review and dev import
verification remain pending.

## GSA issue #5111 [G Updated location boundaries

This directory contains preparation and validation tools for refreshing
the existing Data.gov locations dataset while preserving record IDs,
names, display names, types, and ordering.

### Geographic sources

- States: 2026 Census TIGER/Line State boundaries.
- Counties: 2026 Census TIGER/Line County boundaries.
- Countries: Natural Earth Admin 0 Countries, downloaded shapefile.
- Postal codes: 2025 Census ZIP Code Tabulation Areas (ZCTA5).

### Initial conversion results

| Type | Existing | Replacement candidates |
|------|----------|------------------------|
| States | 51 | 51 |
| Counties | 3141 | 3074 |
| Countries | 250 | 229 |
| Postal-code location records | 60288 | 59566 |
| Total | 63730 | 62920 |

Unmatched records retain their original geometry during merging.

### Important limitations

Census ZCTAs are geographic approximations of USPS ZIP-code
delivery areas. They are not equivalent to USPS ZIP codes.

County and country matches were initially based on names and require
review for administrative changes and geographic equivalence.

The source versions differ by geography; this is not a single
uniformly dated geographic dataset.

### Safety

- Do not commit original or generated location CSVs.
- Do not commit downloaded shapefile archives.
- Do not modify production data as part of dataset preparation.
- Validate the complete merged CSV before importing.
- Test imports against a disposable PostGIS database first.
- Confirm destination table schema, geometry type, and ID mapping.
- Back up the destination before production deployment.
- Obtain review and approval before applying changes.

The importer defaults to a rolled-back dry run. Actual imports
require --apply and a configured LOCATIONS_DATABASE_URL.

## Reproducible dataset build

Download the five compressed source CSV files from the GSA #5111
Google Drive release folder into a local `sources/` directory.

Run:

    python scripts/locations/build_locations.py \
      /path/to/release-package \
      /path/to/output

The build reads the five compressed CSV sources and produces:

- locations_final.csv
- locations_lookup.csv
- locations_provenance.csv
- build_manifest.json

Verified output:
- Records: 63,730
- Invalid geometries: 0
- SHA-256:
  42f20a0e0831f7bbe0dae68292f6e0352eb50d89596d86cdd2f702d6ce8fdafc

Difference analysis against the legacy dataset:
- Added: 0
- Removed: 0
- Changed geometries: 62,920
- Unchanged: 810
- Changed metadata: 0

This is a candidate release. Geographic suitability and
development database import must be reviewed before production use.

The source counts are currently fixed to this candidate release.
Adding new location names requires revising the source inventory
and expected-count validation.


## Release configuration and future updates

The versioned configuration is `release/build_config.json`.
It defines the source CSV filenames, expected row counts and total
for this candidate release. Future releases may update these values
alongside updated source CSVs and documentation.

Use `--expected-count` with `import_locations.py` when an approved
future release has a different record count. The current candidate
continues to require 63,730 records by default.

New location names need unique, approved IDs and must be included in
a documented source CSV. The source data must be regenerated as
needed, not simply patched into the generated final CSV.

## Verified local import

The complete 63,730-record candidate was imported into disposable
PostgreSQL/PostGIS 3.4 on Docker.

- Total rows: 63,730
- Valid geometries: 63,730
- EPSG:4326 geometries: 63,730
- MultiPolygon geometries: 63,730
- Repeat import: passed
- Dry-run validation: passed
- Wrong database name: rejected without modifying records

These tests do not establish compatibility with the deployed GSA
development database.

The comparison results describe existing record IDs: 0 added,
0 removed, 62,920 changed geometries and 810 unchanged records.
They do not establish whether additional locations exist in the
new upstream geographic sources.

Before a development import, coordinate with #devsecops, verify the
actual schema and dependent services, and agree on backup and
rollback procedures.

## Bounding-box geometry for location lookups

The Harvester and Catalog use location geometries as bounding boxes.

During the final dataset build, each original geographic polygon is
converted to its rectangular envelope using Shapely. This conversion
happens before database import, not during lookup or request processing.

The original detailed geometries remain in the documented source CSV
files so the dataset can be rebuilt.

### Local verification

- 63,730 records successfully generated and imported into local PostGIS.
- All generated geometries are valid bounding boxes.
- Arizona contains five boundary coordinates.
- Arizona GeoJSON is 157 characters after import.
- All imported records use SRID 4326.

Final dataset SHA-256:
10b58c78e9031d245058dead2ec0bdc37b568a5799122fc354fe4661d8ef01bf

The revised bounding-box dataset has not yet been imported into GSA dev.
