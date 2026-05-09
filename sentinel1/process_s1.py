# -*- coding: utf-8 -*-
"""
process_s1_gee.py — AWS Batch entry point (GEE + Sentinel-1 pipeline)

Processes a chunk of lots from the master lot list: queries GEE for all
Sentinel-1 GRD acquisitions (2020-2025), computes SAR indices per lot,
saves Parquet, uploads to S3.
One Batch job per lot chunk (e.g. 200 lots). Submit via submit_s1_jobs.py.

Environment variables:
    S3_BUCKET        — bucket name
    S3_MASTER_KEY    — S3 key to master lots GeoParquet (from build_master_lots.py)
    S3_PREFIX        — output prefix                    (default: output/sentinel1)
    GEE_KEY_S3_URI   — S3 URI to service account JSON key
    LOT_OFFSET       — starting index into master lot list
    LOT_LIMIT        — number of lots to process in this job (default: 200)
    START_DATE       — start date                        (default: 2020-01-01)
    END_DATE         — end date                          (default: 2025-12-31)

Formulas (σ° = backscatter in linear scale, converted from dB input):
    RVI   = 4·σ°VH / (σ°VV + σ°VH)           [Kim & van Zyl 2009]
    RATIO = σ°VV / σ°VH                        [linear VV/VH]
    NRB   = (σ°VH − σ°VV) / (σ°VH + σ°VV)    [vegetation-positive]
    RFDI  = (σ°VV − σ°VH) / (σ°VV + σ°VH)    [Mitchard 2012]
    VH    = σ°VH [dB, as acquired]
    VV    = σ°VV [dB, as acquired]
"""

import json
import math
import os
import random
import sys
import time
import logging
import warnings
import pandas as pd
import geopandas as gpd
import ee
import boto3
from botocore.exceptions import BotoCoreError, ClientError
from pathlib import Path
import psutil

warnings.filterwarnings('ignore')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s — %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)


# ── Config ────────────────────────────────────────────────────────────────────
S3_BUCKET      = os.environ.get('S3_BUCKET')
SHP_PATH       = os.environ.get('SHP_PATH')          # s3://ndvi-extraction/shapefiles/BUFFER/2020/2019-2020.shp
S3_PREFIX      = os.environ.get('S3_PREFIX',     'output/sentinel1')
GEE_KEY_S3_URI = os.environ.get('GEE_KEY_S3_URI')
LOT_OFFSET     = int(os.environ.get('LOT_OFFSET', 0))
LOT_LIMIT      = int(os.environ.get('LOT_LIMIT',  100))
START_DATE     = os.environ.get('START_DATE', '2020-01-01')
END_DATE       = os.environ.get('END_DATE',   '2025-12-31')

LOTE_FIELD = 'COD_CG'
SCALE      = 10   # Sentinel-1 native resolution (m)
WORK_DIR   = Path('/tmp/s1')

INDICES = ['rvi', 'ratio', 'nrb', 'rfdi', 'vh', 'vv']

COLS = ['lote', 'fecha', 'imagen_id', 'orbit_pass'] + [
    f'{idx}_{stat}'
    for idx in INDICES
    for stat in ('promedio', 'max', 'min', 'std')
]


# ── Metrics ───────────────────────────────────────────────────────────────────
def log_metrics(label=''):
    mem   = psutil.virtual_memory()
    cpu   = psutil.cpu_percent(interval=1)
    used  = mem.used  / 1024**3
    total = mem.total / 1024**3
    tag   = f"[{label}] " if label else ""
    log.info(f"[METRICS] {tag}RAM: {used:.2f}/{total:.2f} GB ({mem.percent:.1f}%) — CPU: {cpu:.1f}%")


# ── S3 helpers ────────────────────────────────────────────────────────────────
def s3_upload(local_path, s3_key):
    try:
        boto3.client('s3').upload_file(str(local_path), S3_BUCKET, s3_key)
        log.info(f"[S3] Uploaded → s3://{S3_BUCKET}/{s3_key}")
    except (BotoCoreError, ClientError) as e:
        log.error(f"[S3] Upload failed for {Path(local_path).name}: {e}")


def download_gee_key():
    key_s3_key = GEE_KEY_S3_URI.replace(f"s3://{S3_BUCKET}/", "")
    local_path = WORK_DIR / 'gee_key.json'
    boto3.client('s3').download_file(S3_BUCKET, key_s3_key, str(local_path))
    log.info("[GEE] Key downloaded from S3")
    return local_path


def download_shapefile(s3, shp_s3_key):
    shp_stem   = Path(shp_s3_key).stem
    shp_prefix = shp_s3_key.rsplit("/", 1)[0] + "/"
    objects    = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=shp_prefix)
    for obj in objects.get('Contents', []):
        key = obj['Key']
        if Path(key).stem == shp_stem:
            local_path = WORK_DIR / Path(key).name
            s3.download_file(S3_BUCKET, key, str(local_path))
            log.info(f"  Downloaded: {Path(key).name}")
    shp = WORK_DIR / f"{shp_stem}.shp"
    if not shp.exists():
        raise FileNotFoundError(f"Shapefile not found after download: {shp}")
    return shp


# ── GEE helpers ───────────────────────────────────────────────────────────────
def init_gee(key_path):
    with open(key_path) as f:
        email = json.load(f)['client_email']
    credentials = ee.ServiceAccountCredentials(email=email, key_file=str(key_path))
    ee.Initialize(credentials=credentials)
    log.info("[GEE] Initialized")


def gdf_to_fc(gdf):
    # GEE expects WGS84 (EPSG:4326) — reproject before sending
    gdf = gdf.to_crs(epsg=4326).copy()
    gdf['geometry'] = gdf.geometry.simplify(tolerance=0.0001)
    features = [
        ee.Feature(
            ee.Geometry(row.geometry.__geo_interface__),
            {LOTE_FIELD: str(row[LOTE_FIELD])},
        )
        for _, row in gdf.iterrows()
    ]
    return ee.FeatureCollection(features)


def add_indices(image):
    vv_db = image.select('VV')
    vh_db = image.select('VH')

    # dB → linear for index computation
    vv = ee.Image(10).pow(vv_db.divide(10))
    vh = ee.Image(10).pow(vh_db.divide(10))

    rvi   = vh.multiply(4).divide(vv.add(vh)).rename('rvi')
    ratio = vv.divide(vh).rename('ratio')
    nrb   = vh.subtract(vv).divide(vh.add(vv)).rename('nrb')
    rfdi  = vv.subtract(vh).divide(vv.add(vh)).rename('rfdi')

    return (vv_db.rename('vv')
                 .addBands(vh_db.rename('vh'))
                 .addBands([rvi, ratio, nrb, rfdi]))


# ── Zonal stats ───────────────────────────────────────────────────────────────
def extract_year(collection, fc, year, n_lots):
    year_col = collection.filter(ee.Filter.calendarRange(year, year, 'year'))
    count    = year_col.size().getInfo()

    if count == 0:
        log.info(f"Year {year}: no images")
        return []

    batch_size = max(1, min(5, 500 // n_lots))
    n_batches  = math.ceil(count / batch_size)
    log.info(f"Year {year}: {count} images — {n_batches} batch(es) of {batch_size}")

    reducer = (ee.Reducer.mean()
        .combine(ee.Reducer.max(),    sharedInputs=True)
        .combine(ee.Reducer.min(),    sharedInputs=True)
        .combine(ee.Reducer.stdDev(), sharedInputs=True))

    image_list = year_col.toList(count)
    all_features = []

    for b in range(n_batches):
        start = b * batch_size
        batch = ee.ImageCollection(image_list.slice(start, start + batch_size))

        def reduce_image(image):
            return image.reduceRegions(
                collection=fc,
                reducer=reducer,
                scale=SCALE,
            ).map(lambda f: f.set(
                'fecha',      image.date().format('YYYY-MM-dd'),
                'imagen_id',  image.id(),
                'orbit_pass', image.get('orbitProperties_pass'),
            ))

        result_fc = batch.map(reduce_image).flatten()

        for attempt in range(5):
            try:
                t0       = time.time()
                features = result_fc.getInfo()['features']
                log.info(f"Year {year} batch {b+1}/{n_batches}: {len(features)} features in {time.time()-t0:.1f}s")
                all_features.extend(features)
                time.sleep(2)
                break
            except Exception as e:
                is_rate_limit = any(k in str(e).lower() for k in ['too many requests', 'rate', 'quota'])
                wait = (120 if is_rate_limit else 30) * (attempt + 1) + random.randint(0, 30)
                if attempt < 4:
                    log.warning(f"Year {year} batch {b+1}/{n_batches}: retry {attempt+1}/5 — {e} — waiting {wait}s")
                    time.sleep(wait)
                else:
                    raise RuntimeError(f"Year {year} batch {b+1}/{n_batches} failed after 5 attempts: {e}")

    return all_features


def features_to_rows(features):
    rows = []
    for feat in features:
        props = feat.get('properties', {})
        lote  = props.get(LOTE_FIELD)
        if lote is None:
            continue
        row = {
            'lote':       lote,
            'fecha':      props.get('fecha'),
            'imagen_id':  props.get('imagen_id'),
            'orbit_pass': props.get('orbit_pass'),
        }
        for idx in INDICES:
            row[f'{idx}_promedio'] = _round(props.get(f'{idx}_mean'))
            row[f'{idx}_max']      = _round(props.get(f'{idx}_max'))
            row[f'{idx}_min']      = _round(props.get(f'{idx}_min'))
            row[f'{idx}_std']      = _round(props.get(f'{idx}_stdDev'))
        rows.append(row)
    return rows


def _round(val):
    return round(float(val), 4) if val is not None else None


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == '__main__':
    for val, name in [
        (S3_BUCKET,      'S3_BUCKET'),
        (GEE_KEY_S3_URI, 'GEE_KEY_S3_URI'),
        (SHP_PATH,       'SHP_PATH'),
    ]:
        if not val:
            log.error(f"{name} not set. Exiting.")
            sys.exit(1)

    WORK_DIR.mkdir(parents=True, exist_ok=True)

    # Random startup jitter (0-60s) to stagger GEE calls across concurrent jobs
    jitter = random.randint(0, 60)
    log.info(f"Startup jitter: {jitter}s")
    time.sleep(jitter)
    t_inicio = time.time()

    shp_s3_key    = SHP_PATH.replace(f"s3://{S3_BUCKET}/", "")
    campaign_year = Path(shp_s3_key).stem   # e.g. "2019-2020"

    log.info(f"=== Starting S1: {campaign_year} — offset={LOT_OFFSET} limit={LOT_LIMIT} ===")
    log_metrics("start")

    # Auth
    key_path = download_gee_key()
    init_gee(key_path)

    # Load shapefile chunk
    s3         = boto3.client('s3')
    shp_path   = download_shapefile(s3, shp_s3_key)
    master_gdf = gpd.read_file(str(shp_path))
    master_gdf = master_gdf.set_crs(epsg=32615, allow_override=True)

    chunk = master_gdf.iloc[LOT_OFFSET: LOT_OFFSET + LOT_LIMIT].copy()
    chunk = chunk[chunk.geometry.notna() & ~chunk.geometry.is_empty]
    log.info(f"Lots in chunk: {len(chunk)} (offset {LOT_OFFSET} → {LOT_OFFSET + LOT_LIMIT - 1})")

    if chunk.empty:
        log.warning("Empty chunk. Exiting.")
        sys.exit(0)

    # Build GEE objects
    fc  = gdf_to_fc(chunk)
    aoi = fc.geometry()

    collection = (ee.ImageCollection('COPERNICUS/S1_GRD')
        .filterDate(START_DATE, END_DATE)
        .filterBounds(aoi)
        .filter(ee.Filter.eq('instrumentMode', 'IW'))
        .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VV'))
        .filter(ee.Filter.listContains('transmitterReceiverPolarisation', 'VH'))
        .map(add_indices))

    total = collection.size().getInfo()
    log.info(f"S1 images found: {total} ({START_DATE} → {END_DATE})")

    if total == 0:
        log.warning("No Sentinel-1 images found for this AOI and date range. Exiting.")
        sys.exit(0)

    # Extract per year, batching images to stay under GEE's 5000-feature limit
    all_rows = []
    n_lots   = len(chunk)
    for yr in range(int(START_DATE[:4]), int(END_DATE[:4]) + 1):
        log_metrics(f"year-{yr}")
        features = extract_year(collection, fc, yr, n_lots)
        rows     = features_to_rows(features)
        all_rows.extend(rows)
        log.info(f"Year {yr}: {len(rows)} lot-date records")

    # Save Parquet & upload
    df           = pd.DataFrame(all_rows, columns=COLS)
    chunk_tag    = f"{LOT_OFFSET:06d}"
    parquet_path = WORK_DIR / f"chunk_{chunk_tag}_s1_indices.parquet"
    df.to_parquet(str(parquet_path), index=False)
    log.info(f"Parquet: {len(df)} rows — {df['lote'].nunique()} lots")

    s3_key = f"{S3_PREFIX}/{campaign_year}/chunk_{chunk_tag}_s1_indices.parquet"
    s3_upload(parquet_path, s3_key)

    elapsed = time.time() - t_inicio
    log_metrics("done")
    log.info(f"=== Done: {len(df)} records — {elapsed:.1f}s ===")
