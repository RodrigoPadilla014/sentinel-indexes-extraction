# -*- coding: utf-8 -*-
"""
audit_coverage.py — Coverage audit for the Sentinel-1 radar pipeline.

For each campaign year shapefile, scans output parquets and optionally
queries GEE to verify all available S1 dates are present.

Phase 1 (S3): scans output/sentinel1/{campaign_year}/ for chunk parquets.
              Reports which chunks are missing and null rate per chunk.

Phase 2 (GEE): for each chunk, queries GEE for S1 dates that intersect
               each lot and compares against what's in the parquet.
               Distinguishes missing_dates (real gap) from null_dates
               (swath edge, expected).

Output: CSV to output/audit/s1_coverage_{timestamp}.csv

Usage:
    python audit_coverage.py                    # all years, with GEE
    python audit_coverage.py --no-gee           # S3 scan only (fast)
    python audit_coverage.py --year 2025        # one year only
    python audit_coverage.py --chunks 5         # first 5 chunks per year
"""

import argparse
import boto3
import geopandas as gpd
import pandas as pd
import tempfile
import json
import sys
import io
import time
import logging
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from datetime import datetime

warnings.filterwarnings('ignore')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s — %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
S3_BUCKET    = 'ndvi-extraction'
SHP_PREFIX   = 'shapefiles/BUFFER'
S1_PREFIX    = 'output/sentinel1'
GEE_KEY_S3   = 'keys/gee_key.json'
CHUNK_SIZE   = 100
REGION       = 'us-east-1'
LOTE_FIELD   = 'COD_CG'
INDEX_COLS   = ['vh_promedio', 'vv_promedio', 'rvi_promedio']


# ── S3 helpers ────────────────────────────────────────────────────────────────
def campaign_dates(stem):
    parts = stem.split('-')
    return f"{parts[0]}-11-01", f"{parts[1]}-11-01"


def list_shapefiles(s3):
    """Returns sorted list of (folder_year, shp_key, campaign_stem)."""
    paginator = s3.get_paginator('list_objects_v2')
    result = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=SHP_PREFIX + '/', Delimiter='/'):
        for prefix in page.get('CommonPrefixes', []):
            folder = prefix['Prefix'].rstrip('/')
            year   = folder.split('/')[-1]
            resp   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=folder + '/')
            for obj in resp.get('Contents', []):
                if obj['Key'].endswith('.shp'):
                    stem = Path(obj['Key']).stem
                    result.append((year, obj['Key'], stem))
    return sorted(result)


def download_shapefile(s3, shp_key):
    stem   = Path(shp_key).stem
    prefix = shp_key.rsplit('/', 1)[0] + '/'
    tmp    = tempfile.mkdtemp()
    resp   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    for obj in resp.get('Contents', []):
        if Path(obj['Key']).stem == stem:
            local = Path(tmp) / Path(obj['Key']).name
            s3.download_file(S3_BUCKET, obj['Key'], str(local))
    gdf = gpd.read_file(str(Path(tmp) / f"{stem}.shp"))
    return gdf.set_crs(epsg=32615, allow_override=True)


def list_chunk_parquets(s3, campaign_year):
    """Returns set of offsets that have a parquet in S3."""
    prefix = f"{S1_PREFIX}/{campaign_year}/"
    resp   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    offsets = set()
    for obj in resp.get('Contents', []):
        name = Path(obj['Key']).name
        if name.startswith('chunk_') and name.endswith('.parquet'):
            try:
                offsets.add(int(name.split('_')[1]))
            except ValueError:
                pass
    return offsets


def load_chunk_parquet(s3, campaign_year, offset):
    key = f"{S1_PREFIX}/{campaign_year}/chunk_{offset:06d}_s1_indices.parquet"
    try:
        buf = io.BytesIO()
        s3.download_fileobj(S3_BUCKET, key, buf)
        buf.seek(0)
        return pd.read_parquet(buf), key
    except Exception as e:
        return None, key


# ── GEE helpers ───────────────────────────────────────────────────────────────
def init_gee(s3):
    import ee
    buf = io.BytesIO()
    s3.download_fileobj(S3_BUCKET, GEE_KEY_S3, buf)
    key_data = json.loads(buf.getvalue())
    creds = ee.ServiceAccountCredentials(
        email=key_data['client_email'],
        key_data=json.dumps(key_data)
    )
    ee.Initialize(creds)
    log.info('[GEE] Initialized')


def build_s1_collection(start_date, end_date):
    import ee
    return (ee.ImageCollection('COPERNICUS/S1_GRD')
        .filterDate(start_date, end_date)
        .filter(ee.Filter.eq('instrumentMode', 'IW'))
        .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VV'))
        .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VH')))


def gdf_to_fc(gdf):
    import ee
    # GEE requires WGS84
    gdf = gdf.to_crs(epsg=4326).copy()
    gdf['geometry'] = gdf.geometry.simplify(tolerance=0.0001)
    return ee.FeatureCollection([
        ee.Feature(
            ee.Geometry(row.geometry.__geo_interface__),
            {LOTE_FIELD: str(row[LOTE_FIELD])},
        )
        for _, row in gdf.iterrows()
    ])


def gee_dates_per_lot(fc, collection):
    import ee

    def add_dates(feature):
        dates = (collection
            .filterBounds(feature.geometry())
            .aggregate_array('system:time_start'))
        return feature.set('gee_dates', dates)

    result = fc.map(add_dates).getInfo()
    out = {}
    for f in result['features']:
        lote    = f['properties'][LOTE_FIELD]
        ms_list = f['properties'].get('gee_dates') or []
        out[lote] = sorted(set(
            datetime.utcfromtimestamp(ms / 1000).strftime('%Y-%m-%d')
            for ms in ms_list
        ))
    return out


# ── Parquet analysis ──────────────────────────────────────────────────────────
def analyze_parquet(df):
    existing_cols = [c for c in INDEX_COLS if c in df.columns]
    result = {}
    for lote, grp in df.groupby('lote'):
        has_value   = grp[existing_cols].notna().any(axis=1)
        all_dates   = sorted(grp['fecha'].dropna().unique().tolist())
        valid_dates = sorted(grp.loc[has_value,  'fecha'].dropna().unique().tolist())
        null_dates  = sorted(grp.loc[~has_value, 'fecha'].dropna().unique().tolist())
        result[str(lote)] = {
            'all_dates':   all_dates,
            'valid_dates': valid_dates,
            'null_dates':  null_dates,
        }
    return result


# ── Chunk audit ───────────────────────────────────────────────────────────────
def audit_chunk(s3, chunk_gdf, campaign_year, offset, use_gee, collection):
    rows = []

    df, _ = load_chunk_parquet(s3, campaign_year, offset)
    parquet_exists = df is not None
    parquet_stats  = analyze_parquet(df) if parquet_exists else {}

    gee_dates_map = {}
    if use_gee and parquet_exists:
        try:
            fc = gdf_to_fc(chunk_gdf)
            gee_dates_map = gee_dates_per_lot(fc, collection)
        except Exception as e:
            log.warning(f'  [GEE] {campaign_year} chunk {offset}: {e}')

    for _, lot in chunk_gdf.iterrows():
        lote  = str(lot[LOTE_FIELD])
        stats = parquet_stats.get(lote, {})

        gee_dates   = set(gee_dates_map.get(lote, []))
        all_dates   = set(stats.get('all_dates',  []))
        valid_dates = set(stats.get('valid_dates', []))
        null_dates  = set(stats.get('null_dates',  []))

        missing_dates = sorted(gee_dates - all_dates)
        gee_n     = len(gee_dates)
        missing_n = len(missing_dates)
        pct       = round((gee_n - missing_n) / gee_n * 100, 1) if gee_n else None

        rows.append({
            'campaign':          campaign_year,
            'lote':              lote,
            'chunk_offset':      offset,
            'parquet_exists':    parquet_exists,
            'gee_dates':         gee_n,
            'parquet_all_dates': len(all_dates),
            'valid_dates':       len(valid_dates),
            'null_dates':        len(null_dates),
            'missing_dates':     missing_n,
            'missing_dates_list': '|'.join(missing_dates) if missing_dates else '',
            'swath_edge_dates':  len(null_dates),
            'coverage_pct':      pct,
        })

    log.info(
        f'  {campaign_year} chunk {offset:06d}: '
        f'{"OK" if parquet_exists else "MISSING"} — '
        f'{len(rows)} lots'
        + (f' — GEE: {len(gee_dates_map)} lots' if gee_dates_map else '')
    )
    return rows


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--no-gee',  action='store_true', help='S3 scan only, skip GEE phase')
    parser.add_argument('--year',    type=str, default=None, help='Audit one folder year only (e.g. 2025)')
    parser.add_argument('--chunks',  type=int, default=None, help='Limit to first N chunks per year')
    parser.add_argument('--workers', type=int, default=4,    help='Parallel threads for GEE calls (default: 4)')
    args = parser.parse_args()

    use_gee = not args.no_gee
    s3      = boto3.client('s3', region_name=REGION)

    shapefiles = list_shapefiles(s3)
    if args.year:
        shapefiles = [(y, k, s) for y, k, s in shapefiles if y == args.year]

    if not shapefiles:
        log.error('No shapefiles found.')
        sys.exit(1)

    if use_gee:
        init_gee(s3)

    all_rows = []

    for folder_year, shp_key, campaign_stem in shapefiles:
        start_date, end_date = campaign_dates(campaign_stem)
        log.info(f'\n=== {campaign_stem} ({folder_year}) — {start_date} -> {end_date} ===')

        log.info('  Downloading shapefile...')
        gdf = download_shapefile(s3, shp_key)
        n_lots   = len(gdf)
        n_chunks = -(-n_lots // CHUNK_SIZE)   # ceiling division
        log.info(f'  Lots: {n_lots}  |  Chunks: {n_chunks}')

        existing_offsets = list_chunk_parquets(s3, campaign_stem)
        all_offsets      = [i * CHUNK_SIZE for i in range(n_chunks)]
        if args.chunks:
            all_offsets = all_offsets[:args.chunks]

        missing_chunks = [o for o in all_offsets if o not in existing_offsets]
        log.info(f'  Parquets found: {len(existing_offsets)}  |  Missing chunks: {len(missing_chunks)}')

        collection = None
        if use_gee:
            collection = build_s1_collection(start_date, end_date)

        def process(offset):
            chunk_gdf = gdf.iloc[offset: offset + CHUNK_SIZE].copy()
            chunk_gdf = chunk_gdf[chunk_gdf.geometry.notna() & ~chunk_gdf.geometry.is_empty]
            return audit_chunk(s3, chunk_gdf, campaign_stem, offset, use_gee, collection)

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futures = {pool.submit(process, off): off for off in all_offsets}
            for fut in as_completed(futures):
                try:
                    all_rows.extend(fut.result())
                except Exception as e:
                    log.error(f'  {campaign_stem} chunk {futures[fut]}: {e}')

    # Build report
    report    = pd.DataFrame(all_rows)
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')

    # Summary
    print('\n' + '=' * 60)
    print('S1 COVERAGE REPORT')
    print('=' * 60)
    total     = len(report)
    missing_p = report['parquet_exists'].eq(False).sum()
    print(f'Total lots audited   : {total}')
    print(f'Lots missing parquet : {missing_p} ({missing_p/total*100:.1f}%)')

    for camp in sorted(report['campaign'].unique()):
        sub = report[report['campaign'] == camp]
        mp  = sub['parquet_exists'].eq(False).sum()
        print(f'  {camp}: {len(sub)} lots, {mp} missing parquet')

    if use_gee and report['gee_dates'].notna().any():
        gaps    = report[report['missing_dates'] > 0]
        perfect = report[report['coverage_pct'] == 100.0]
        swath   = report[report['null_dates'] > 0]
        print(f'\nLots with 100% coverage     : {len(perfect)} ({len(perfect)/total*100:.1f}%)')
        print(f'Lots with missing dates     : {len(gaps)}    ({len(gaps)/total*100:.1f}%)')
        print(f'Lots with swath-edge nulls  : {len(swath)}   ({len(swath)/total*100:.1f}%)')

    print('=' * 60)

    # Upload to S3
    csv_key = f"output/audit/s1_coverage_{timestamp}.csv"
    buf = io.StringIO()
    report.to_csv(buf, index=False)
    s3.put_object(Bucket=S3_BUCKET, Key=csv_key, Body=buf.getvalue().encode())
    log.info(f'Report -> s3://{S3_BUCKET}/{csv_key}')


if __name__ == '__main__':
    main()
