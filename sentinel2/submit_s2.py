# -*- coding: utf-8 -*-
"""
submit_s2.py — Submit Sentinel-2 vegetation jobs to AWS Batch.

For each year shapefile in shapefiles/BUFFER/, queries STAC for all available
Sentinel-2 dates within the campaign year range, then submits two jobs per date:
one for the VI pipeline (EVI2, LSWI, GNDVI, NDRE, NDVIre, CIre) and one for
the NDVI pipeline (NDVI, NDWI-11, MSI-11).

Usage:
    python submit_s2.py                    # all years, all dates
    python submit_s2.py --year 2020        # one year only
    python submit_s2.py --jobs 4           # first N dates (test)
    python submit_s2.py --dry-run          # print, don't submit
"""

import argparse
import boto3
import geopandas as gpd
import json
import tempfile
from datetime import datetime
from pathlib import Path
from pystac_client import Client

# -- Config --------------------------------------------------------------------
S3_BUCKET      = "ndvi-extraction"
SHP_PREFIX     = "shapefiles/BUFFER"
S3_PREFIX_VI   = "output/sentinel2/vi"
S3_PREFIX_NDVI = "output/sentinel2/ndvi"
JOB_QUEUE      = "ndvi-extraction-queue"
JOB_DEF_VEG    = "ndvi-extraction-vegetation"
REGION         = "us-east-1"
STAC_URL       = "https://earth-search.aws.element84.com/v1"
CLOUD_MAX      = 100


def campaign_dates(stem):
    """'2019-2020' -> ('2019-11-01', '2020-11-01')"""
    parts = stem.split('-')
    return f"{parts[0]}-11-01", f"{parts[1]}-11-01"


def list_shapefiles(s3):
    paginator = s3.get_paginator('list_objects_v2')
    result = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=SHP_PREFIX + "/", Delimiter="/"):
        for prefix in page.get('CommonPrefixes', []):
            folder = prefix['Prefix'].rstrip('/')
            year   = folder.split('/')[-1]
            resp   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=folder + "/")
            for obj in resp.get('Contents', []):
                if obj['Key'].endswith('.shp'):
                    stem = Path(obj['Key']).stem
                    result.append((year, obj['Key'], stem))
    return sorted(result)


def get_bbox(s3, shp_key):
    """Download shapefile and return WGS84 bounding box."""
    stem   = Path(shp_key).stem
    prefix = shp_key.rsplit("/", 1)[0] + "/"
    with tempfile.TemporaryDirectory() as tmp:
        resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
        for obj in resp.get('Contents', []):
            if Path(obj['Key']).stem == stem:
                local = Path(tmp) / Path(obj['Key']).name
                s3.download_file(S3_BUCKET, obj['Key'], str(local))
        gdf = gpd.read_file(str(Path(tmp) / f"{stem}.shp"))
        gdf = gdf.set_crs(epsg=32615, allow_override=True)
        return list(gdf.to_crs(epsg=4326).total_bounds)  # [minx, miny, maxx, maxy]


def query_stac_dates(bbox, start_date, end_date):
    """Return sorted list of unique YYYY-MM-DD dates with available S2 imagery."""
    client = Client.open(STAC_URL)
    search = client.search(
        collections=['sentinel-2-l2a'],
        bbox=bbox,
        datetime=f"{start_date}T00:00:00Z/{end_date}T23:59:59Z",
        max_items=2000,
    )
    dates = set()
    for item in search.items():
        dt = item.datetime or item.properties.get('datetime', '')
        if dt:
            dates.add(str(dt)[:10])   # "YYYY-MM-DD"
    return sorted(dates)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--year',       type=str, default=None, help='Folder year to process (e.g. 2020)')
    parser.add_argument('--jobs',       type=int, default=None, help='Max job pairs to submit (test limiter)')
    parser.add_argument('--dates-file', type=str, default=None, help='Path to text file with one YYYY-MM-DD date per line — skips STAC discovery')
    parser.add_argument('--dry-run',    action='store_true',    help='Print jobs without submitting')
    args = parser.parse_args()

    # Load fixed dates from file if provided
    fixed_dates = None
    if args.dates_file:
        with open(args.dates_file) as f:
            fixed_dates = sorted(
                line.strip() for line in f
                if line.strip() and not line.startswith('#')
            )
        print(f"Using {len(fixed_dates)} date(s) from {args.dates_file}")

    s3    = boto3.client('s3',    region_name=REGION)
    batch = boto3.client('batch', region_name=REGION)

    shapefiles = list_shapefiles(s3)
    if args.year:
        shapefiles = [(y, k, s) for y, k, s in shapefiles if y == args.year]

    if not shapefiles:
        print("No shapefiles found.")
        return

    all_jobs        = []
    total_submitted = 0

    for folder_year, shp_key, campaign_stem in shapefiles:
        start_date, end_date = campaign_dates(campaign_stem)
        shp_uri = f"s3://{S3_BUCKET}/{shp_key}"

        print(f"\n-- {campaign_stem} ({folder_year}) --")
        print(f"   Date range: {start_date} -> {end_date}")

        if fixed_dates is not None:
            dates = fixed_dates
            print(f"   Using {len(dates)} date(s) from file (skipping STAC)")
        else:
            print(f"   Querying STAC for available dates...")
            bbox  = get_bbox(s3, shp_key)
            dates = query_stac_dates(bbox, start_date, end_date)
            print(f"   Found {len(dates)} date(s)")

        if args.jobs is not None:
            remaining = args.jobs - total_submitted
            if remaining <= 0:
                break
            dates = dates[:remaining]

        for date_str in dates:
            date_tag = date_str.replace('-', '')

            for script_type, s3_prefix, suffix in [
                ('vi',   S3_PREFIX_VI,   'vi'),
                ('ndvi', S3_PREFIX_NDVI, 'ndvi'),
            ]:
                job_name = f"s2-{campaign_stem}-{date_tag}-{script_type}"

                if args.dry_run:
                    print(f"   [DRY RUN] {job_name}")
                    all_jobs.append({'job_name': job_name, 'campaign': campaign_stem,
                                     'date': date_str, 'type': script_type})
                    continue

                resp = batch.submit_job(
                    jobName=job_name,
                    jobQueue=JOB_QUEUE,
                    jobDefinition=JOB_DEF_VEG,
                    containerOverrides={
                        'environment': [
                            {'name': 'SCRIPT_TYPE',  'value': script_type},
                            {'name': 'S3_BUCKET',    'value': S3_BUCKET},
                            {'name': 'SHP_PATH',     'value': shp_uri},
                            {'name': 'TARGET_DATE',  'value': date_str},
                            {'name': 'S3_PREFIX',    'value': s3_prefix},
                        ]
                    }
                )
                all_jobs.append({
                    'job_id':   resp['jobId'],
                    'job_name': job_name,
                    'campaign': campaign_stem,
                    'date':     date_str,
                    'type':     script_type,
                })
                print(f"   Submitted: {job_name}  [{resp['jobId']}]")

            total_submitted += 1
            if args.jobs is not None and total_submitted >= args.jobs:
                break

        if args.jobs is not None and total_submitted >= args.jobs:
            break

    if not args.dry_run and all_jobs:
        log_path = Path(__file__).parent / f"job_ids_s2_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(log_path, 'w') as f:
            json.dump(all_jobs, f, indent=2)
        print(f"\nJob IDs saved -> {log_path}")

    verb = "Would submit" if args.dry_run else "Submitted"
    print(f"\n{verb} {len(all_jobs)} S2 job(s) total ({len(all_jobs)//2} dates × 2 scripts).")


if __name__ == '__main__':
    main()
