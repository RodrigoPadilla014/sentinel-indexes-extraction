# -*- coding: utf-8 -*-
"""
submit_s1.py — Submit Sentinel-1 radar jobs to AWS Batch.

For each year shapefile in shapefiles/BUFFER/, downloads it to count lots,
then submits one Batch job per 100-lot chunk. Each job processes the full
campaign year date range (Nov 1 -> Nov 1).

Usage:
    python submit_s1.py                        # all years, all chunks
    python submit_s1.py --year 2020            # one year only
    python submit_s1.py --jobs 3               # first 3 chunks (test)
    python submit_s1.py --dry-run              # print jobs, don't submit
"""

import argparse
import boto3
import geopandas as gpd
import json
import math
import tempfile
from datetime import datetime
from pathlib import Path

# -- Config --------------------------------------------------------------------
S3_BUCKET      = "ndvi-extraction"
SHP_PREFIX     = "shapefiles/BUFFER"
S3_PREFIX      = "output/sentinel1"
GEE_KEY_S3_URI = f"s3://{S3_BUCKET}/keys/gee_key.json"
JOB_QUEUE      = "ndvi-extraction-queue"
JOB_DEFINITION = "ndvi-extraction-radar"
REGION         = "us-east-1"
CHUNK_SIZE     = 100


def campaign_dates(stem):
    """'2019-2020' -> ('2019-11-01', '2020-11-01')"""
    parts = stem.split('-')
    return f"{parts[0]}-11-01", f"{parts[1]}-11-01"


def list_shapefiles(s3):
    """Returns list of (folder_year, shp_key, campaign_stem) tuples."""
    paginator = s3.get_paginator('list_objects_v2')
    result = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=SHP_PREFIX + "/", Delimiter="/"):
        for prefix in page.get('CommonPrefixes', []):
            folder = prefix['Prefix'].rstrip('/')   # shapefiles/BUFFER/2020
            year   = folder.split('/')[-1]
            # find the .shp in this folder
            resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=folder + "/")
            for obj in resp.get('Contents', []):
                if obj['Key'].endswith('.shp'):
                    stem = Path(obj['Key']).stem   # "2019-2020"
                    result.append((year, obj['Key'], stem))
    return sorted(result)


def count_lots(s3, shp_key):
    """Download shapefile and return row count."""
    stem   = Path(shp_key).stem
    prefix = shp_key.rsplit("/", 1)[0] + "/"
    with tempfile.TemporaryDirectory() as tmp:
        resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
        for obj in resp.get('Contents', []):
            if Path(obj['Key']).stem == stem:
                local = Path(tmp) / Path(obj['Key']).name
                s3.download_file(S3_BUCKET, obj['Key'], str(local))
        gdf = gpd.read_file(str(Path(tmp) / f"{stem}.shp"))
    return len(gdf)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--year',         type=str,  default=None, help='Process only this folder year (e.g. 2020)')
    parser.add_argument('--jobs',         type=int,  default=None, help='Max chunks to submit (test limiter)')
    parser.add_argument('--start-date',   type=str,  default=None, help='Override start date YYYY-MM-DD (default: campaign start)')
    parser.add_argument('--end-date',     type=str,  default=None, help='Override end date YYYY-MM-DD (default: campaign end)')
    parser.add_argument('--start-offset', type=int,  default=0,    help='Skip chunks before this lot offset (default: 0)')
    parser.add_argument('--dry-run',      action='store_true',      help='Print jobs without submitting')
    args = parser.parse_args()

    s3    = boto3.client('s3',    region_name=REGION)
    batch = boto3.client('batch', region_name=REGION)

    shapefiles = list_shapefiles(s3)
    if args.year:
        shapefiles = [(y, k, s) for y, k, s in shapefiles if y == args.year]

    if not shapefiles:
        print("No shapefiles found.")
        return

    all_jobs   = []
    total_submitted = 0

    for folder_year, shp_key, campaign_stem in shapefiles:
        default_start, default_end = campaign_dates(campaign_stem)
        start_date = args.start_date or default_start
        end_date   = args.end_date   or default_end
        shp_uri    = f"s3://{S3_BUCKET}/{shp_key}"

        print(f"\n-- {campaign_stem} ({folder_year}) --")
        print(f"   SHP:  {shp_uri}")
        print(f"   Date range: {start_date} -> {end_date}")

        n_lots   = count_lots(s3, shp_key)
        n_chunks = math.ceil(n_lots / CHUNK_SIZE)
        print(f"   Lots: {n_lots}  |  Chunks: {n_chunks}  |  Chunk size: {CHUNK_SIZE}")

        offsets = [i * CHUNK_SIZE for i in range(n_chunks) if i * CHUNK_SIZE >= args.start_offset]
        if args.jobs is not None:
            remaining = args.jobs - total_submitted
            if remaining <= 0:
                break
            offsets = offsets[:remaining]

        for offset in offsets:
            limit    = min(CHUNK_SIZE, n_lots - offset)
            job_name = f"s1-{campaign_stem}-chunk-{offset:06d}"

            if args.dry_run:
                print(f"   [DRY RUN] {job_name}  lots {offset}–{offset+limit-1}")
                all_jobs.append({'job_name': job_name, 'campaign': campaign_stem,
                                 'offset': offset, 'limit': limit})
                continue

            resp = batch.submit_job(
                jobName=job_name,
                jobQueue=JOB_QUEUE,
                jobDefinition=JOB_DEFINITION,
                containerOverrides={
                    'environment': [
                        {'name': 'S3_BUCKET',      'value': S3_BUCKET},
                        {'name': 'SHP_PATH',       'value': shp_uri},
                        {'name': 'S3_PREFIX',      'value': S3_PREFIX},
                        {'name': 'GEE_KEY_S3_URI', 'value': GEE_KEY_S3_URI},
                        {'name': 'LOT_OFFSET',     'value': str(offset)},
                        {'name': 'LOT_LIMIT',      'value': str(limit)},
                        {'name': 'START_DATE',     'value': start_date},
                        {'name': 'END_DATE',       'value': end_date},
                    ]
                }
            )
            all_jobs.append({
                'job_id':   resp['jobId'],
                'job_name': job_name,
                'campaign': campaign_stem,
                'offset':   offset,
                'limit':    limit,
            })
            total_submitted += 1
            print(f"   Submitted: {job_name}  [{resp['jobId']}]")

        if args.jobs is not None and total_submitted >= args.jobs:
            break

    if not args.dry_run and all_jobs:
        log_path = Path(__file__).parent / f"job_ids_s1_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(log_path, 'w') as f:
            json.dump(all_jobs, f, indent=2)
        print(f"\nJob IDs saved -> {log_path}")

    verb = "Would submit" if args.dry_run else "Submitted"
    print(f"\n{verb} {len(all_jobs)} S1 job(s) total.")


if __name__ == '__main__':
    main()
