# -*- coding: utf-8 -*-
"""
audit_vegetation_coverage.py — Coverage audit for the Sentinel-2 pipelines.

For each shapefile in shapefiles/BUFFER/, queries STAC for all available S2
dates in the campaign year range, then checks whether the corresponding output
parquets exist and have valid (non-null) data.

Writes two CSVs to output/audit/:
    s2_vi_coverage_{timestamp}.csv
    s2_ndvi_coverage_{timestamp}.csv

Columns: campaign | date | stac_available | parquet_exists | lots_total | lots_valid | lots_null | pct_valid

Environment variables (when run as a Batch job):
    S3_BUCKET  — bucket name (default: ndvi-extraction)
    S3_AUDIT_PREFIX — output prefix (default: output/audit)

Can also be run locally with AWS credentials configured.
"""

import io
import os
import sys
import logging
import tempfile
import warnings
from datetime import datetime
from pathlib import Path

import boto3
import geopandas as gpd
import pandas as pd
from pystac_client import Client

warnings.filterwarnings('ignore')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s — %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)

S3_BUCKET      = os.environ.get('S3_BUCKET',       'ndvi-extraction')
S3_AUDIT_PREFIX = os.environ.get('S3_AUDIT_PREFIX', 'output/audit')
SHP_PREFIX     = 'shapefiles/BUFFER'
S3_PREFIX_VI   = 'output/sentinel2/vi'
S3_PREFIX_NDVI = 'output/sentinel2/ndvi'
STAC_URL       = 'https://earth-search.aws.element84.com/v1'
CLOUD_MAX      = 100

# Index column used to check for valid data per pipeline
CHECK_COL = {
    'vi':   'evi2_promedio',
    'ndvi': 'ndvi_promedio',
}


def campaign_dates(stem):
    parts = stem.split('-')
    return f"{parts[0]}-11-01", f"{parts[1]}-11-01"


def list_shapefiles(s3):
    paginator = s3.get_paginator('list_objects_v2')
    result = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=SHP_PREFIX + '/', Delimiter='/'):
        for prefix in page.get('CommonPrefixes', []):
            folder = prefix['Prefix'].rstrip('/')
            resp   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=folder + '/')
            for obj in resp.get('Contents', []):
                if obj['Key'].endswith('.shp'):
                    result.append(obj['Key'])
    return sorted(result)


def get_lot_count_and_bbox(s3, shp_key):
    stem   = Path(shp_key).stem
    prefix = shp_key.rsplit('/', 1)[0] + '/'
    with tempfile.TemporaryDirectory() as tmp:
        resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
        for obj in resp.get('Contents', []):
            if Path(obj['Key']).stem == stem:
                local = Path(tmp) / Path(obj['Key']).name
                s3.download_file(S3_BUCKET, obj['Key'], str(local))
        gdf  = gpd.read_file(str(Path(tmp) / f"{stem}.shp"))
        gdf  = gdf.set_crs(epsg=32615, allow_override=True)
        bbox = list(gdf.to_crs(epsg=4326).total_bounds)
    return len(gdf), bbox


def query_stac_dates(bbox, start_date, end_date):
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
            dates.add(str(dt)[:10])
    return sorted(dates)


def list_parquet_dates(s3, prefix, campaign_year):
    """Return set of YYYYMMDD strings for parquets that exist in S3."""
    resp  = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"{prefix}/{campaign_year}/")
    dates = set()
    for obj in resp.get('Contents', []):
        name = Path(obj['Key']).name
        if name.endswith('.parquet') and len(name) >= 8:
            dates.add(name[:8])   # "20200415_indices_vi.parquet" → "20200415"
    return dates


def check_parquet(s3, s3_key, check_col):
    """Download parquet and return (lots_total, lots_valid, lots_null)."""
    try:
        buf = io.BytesIO()
        s3.download_fileobj(S3_BUCKET, s3_key, buf)
        buf.seek(0)
        df          = pd.read_parquet(buf)
        lots_total  = len(df)
        lots_valid  = int(df[check_col].notna().sum()) if check_col in df.columns else 0
        lots_null   = lots_total - lots_valid
        return lots_total, lots_valid, lots_null
    except Exception as e:
        log.warning(f"Could not read {s3_key}: {e}")
        return None, None, None


def audit_pipeline(s3, pipeline, s3_prefix, fixed_dates=None):
    rows = []
    shapefiles = list_shapefiles(s3)

    for shp_key in shapefiles:
        campaign_year        = Path(shp_key).stem
        start_date, end_date = campaign_dates(campaign_year)

        log.info(f"[{pipeline.upper()}] {campaign_year}: loading shapefile...")
        n_lots, bbox = get_lot_count_and_bbox(s3, shp_key)
        parq_dates   = list_parquet_dates(s3, s3_prefix, campaign_year)
        check_col    = CHECK_COL[pipeline]

        if fixed_dates is not None:
            dates_to_check = fixed_dates
            log.info(f"  Using {len(dates_to_check)} date(s) from file (skipping STAC)")
        else:
            log.info(f"  Querying STAC...")
            stac_dates     = query_stac_dates(bbox, start_date, end_date)
            dates_to_check = stac_dates
            log.info(f"  STAC dates: {len(stac_dates)}  |  Parquets found: {len(parq_dates)}")

        for date_str in dates_to_check:
            date_tag       = date_str.replace('-', '')
            parquet_exists = date_tag in parq_dates
            lots_total = lots_valid = lots_null = None
            pct_valid  = None

            if parquet_exists:
                suffix   = 'vi' if pipeline == 'vi' else 'ndvi'
                s3_key   = f"{s3_prefix}/{campaign_year}/{date_tag}_indices_{suffix}.parquet"
                lots_total, lots_valid, lots_null = check_parquet(s3, s3_key, check_col)
                if lots_total:
                    pct_valid = round(lots_valid / lots_total * 100, 1)

            rows.append({
                'campaign':      campaign_year,
                'date':          date_str,
                'stac_available': fixed_dates is None,
                'parquet_exists': parquet_exists,
                'lots_total':    lots_total if lots_total is not None else n_lots,
                'lots_valid':    lots_valid,
                'lots_null':     lots_null,
                'pct_valid':     pct_valid,
            })

    return pd.DataFrame(rows)


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--dates-file', type=str, default=None,
                        help='Text file with one YYYY-MM-DD per line — audits only those dates, skips STAC')
    args = parser.parse_args()

    fixed_dates = None
    if args.dates_file:
        with open(args.dates_file) as f:
            fixed_dates = sorted(
                line.strip() for line in f
                if line.strip() and not line.startswith('#')
            )
        log.info(f"Auditing {len(fixed_dates)} specific date(s) from {args.dates_file}")

    s3        = boto3.client('s3')
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    for pipeline, s3_prefix in [('vi', S3_PREFIX_VI), ('ndvi', S3_PREFIX_NDVI)]:
        log.info(f"=== Auditing {pipeline.upper()} pipeline ===")
        df = audit_pipeline(s3, pipeline, s3_prefix, fixed_dates=fixed_dates)

        missing  = df[~df['parquet_exists']].shape[0]
        complete = df[df['parquet_exists']].shape[0]
        log.info(f"  Complete: {complete}  |  Missing: {missing}  |  Total dates: {len(df)}")

        csv_key = f"{S3_AUDIT_PREFIX}/s2_{pipeline}_coverage_{timestamp}.csv"
        buf     = io.StringIO()
        df.to_csv(buf, index=False)
        s3.put_object(Bucket=S3_BUCKET, Key=csv_key, Body=buf.getvalue().encode())
        log.info(f"  Report → s3://{S3_BUCKET}/{csv_key}")

    log.info("=== Audit complete ===")


if __name__ == '__main__':
    main()
