# -*- coding: utf-8 -*-
"""
process_vi.py — AWS Batch entry point (VI pipeline)

Processes a single shapefile: queries STAC for Sentinel-2 imagery,
computes EVI2, LSWI, GNDVI, NDRE, NDVIre, CIre per lot, saves Parquet,
uploads to S3. One Batch job per shapefile.

Environment variables (set by Batch at submission time):
    SHP_PATH   — S3 URI to the .shp file  (e.g. s3://ndvi-extraction/STAC/2020/20200115.shp)
    S3_BUCKET  — bucket name              (e.g. ndvi-extraction)
    S3_PREFIX  — output prefix            (default: output/stac_vi)

Bands fetched (Element84 asset keys):
    nir      → B8  (10m)
    red      → B4  (10m)
    swir16   → B11 (20m, resampled to 10m)
    green    → B3  (10m)
    rededge1 → B5  (20m, resampled to 10m)
    nir08    → B8A (20m, resampled to 10m)

Formulas:
    EVI2   = 2.5 * (NIR - Red) / (NIR + 2.4*Red + 1)
    LSWI   = (NIR - SWIR16) / (NIR + SWIR16)
    GNDVI  = (NIR - Green)  / (NIR + Green)
    NDRE   = (NIR - RE1)    / (NIR + RE1)
    NDVIre = (B8A - RE1)    / (B8A + RE1)
    CIre   = (B8A / RE1)    - 1
"""

import os
import re
import sys
import time
import logging
import warnings
import numpy as np
import pandas as pd
import geopandas as gpd
import rasterio
from rasterio.windows import from_bounds as window_from_bounds
from rasterio.enums import Resampling
from shapely.geometry import box
from pystac_client import Client
from datetime import datetime
from pathlib import Path
import boto3
from botocore.exceptions import BotoCoreError, ClientError
import psutil
from rasterstats import zonal_stats

warnings.filterwarnings('ignore')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s — %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger(__name__)


# ── Config ────────────────────────────────────────────────────────────────────
SHP_PATH    = os.environ.get('SHP_PATH')
S3_BUCKET   = os.environ.get('S3_BUCKET')
S3_PREFIX   = os.environ.get('S3_PREFIX', 'output/sentinel2/vi')
TARGET_DATE = os.environ.get('TARGET_DATE')  # YYYY-MM-DD, set by submit script

STAC_URL   = "https://earth-search.aws.element84.com/v1"
CLOUD_MAX  = 100
LOTE_FIELD = "COD_CG"

NIR_KEY      = "nir"       # B8  10m
RED_KEY      = "red"       # B4  10m
SWIR16_KEY   = "swir16"    # B11 20m
GREEN_KEY    = "green"     # B3  10m
REDEDGE1_KEY = "rededge1"  # B5  20m
NIR08_KEY    = "nir08"     # B8A 20m

REQUIRED_ASSETS = (NIR_KEY, RED_KEY, SWIR16_KEY, GREEN_KEY, REDEDGE1_KEY, NIR08_KEY)

WORK_DIR = Path('/tmp/ndvi_vi')

INDICES = ['evi2', 'lswi', 'gndvi', 'ndre', 'ndvire', 'cire']

COLS = (
    ['lote', 'fecha', 'imagen_id'] +
    [f'{idx}_{stat}' for idx in INDICES for stat in ('promedio', 'max', 'min', 'std')]
)


# ── Metrics ───────────────────────────────────────────────────────────────────
def log_metrics(label=""):
    mem  = psutil.virtual_memory()
    cpu  = psutil.cpu_percent(interval=1)
    used = mem.used  / 1024**3
    total= mem.total / 1024**3
    tag  = f"[{label}] " if label else ""
    log.info(f"[METRICS] {tag}RAM: {used:.2f}/{total:.2f} GB ({mem.percent:.1f}%) — CPU: {cpu:.1f}%")


# ── S3 helpers ────────────────────────────────────────────────────────────────
def s3_upload(local_path, s3_key):
    try:
        boto3.client('s3').upload_file(str(local_path), S3_BUCKET, s3_key)
        log.info(f"[S3] Uploaded → s3://{S3_BUCKET}/{s3_key}")
    except (BotoCoreError, ClientError) as e:
        log.error(f"[S3] Upload failed for {Path(local_path).name}: {e}")


# ── Index computation ─────────────────────────────────────────────────────────
def _ratio(a, b):
    a, b = a.astype(float), b.astype(float)
    with np.errstate(invalid='ignore', divide='ignore'):
        s = a + b
        return np.where((a > 0) & (b > 0) & (s > 0), (a - b) / s, np.nan)

def _evi2(nir, red):
    # divide by 10000: Sentinel-2 L2A COGs are DN (0-10000), +1 constant assumes reflectance (0-1)
    n = nir.astype(float) / 10000.0
    r = red.astype(float) / 10000.0
    with np.errstate(invalid='ignore', divide='ignore'):
        denom = n + 2.4 * r + 1
        return np.where((n > 0) & (r > 0) & (denom != 0), 2.5 * (n - r) / denom, np.nan)

def _cire(nir08, re1):
    n, r = nir08.astype(float), re1.astype(float)
    with np.errstate(invalid='ignore', divide='ignore'):
        return np.where((n > 0) & (r > 0), n / r - 1, np.nan)


# ── Accumulate + finalize ─────────────────────────────────────────────────────
def _accumulate(lot_data, key, cod_cg, stat, imagen_id):
    count = stat.get('count') or 0
    if cod_cg not in lot_data:
        lot_data[cod_cg] = {'imagen_id': imagen_id}
    if count == 0 or stat.get('mean') is None:
        if key not in lot_data[cod_cg]:
            lot_data[cod_cg][key] = {'count': 0, 'sum': 0.0, 'sum_sq': 0.0, 'max': None, 'min': None}
        return

    mean = stat['mean']
    std  = stat.get('std') or 0.0
    if key not in lot_data[cod_cg] or lot_data[cod_cg][key]['count'] == 0:
        lot_data[cod_cg][key] = {
            'count':  count,
            'sum':    mean * count,
            'sum_sq': (std**2 + mean**2) * count,
            'max':    stat['max'],
            'min':    stat['min'],
        }
    else:
        d = lot_data[cod_cg][key]
        d['count']  += count
        d['sum']    += mean * count
        d['sum_sq'] += (std**2 + mean**2) * count
        d['max']     = max(d['max'], stat['max'])
        d['min']     = min(d['min'], stat['min'])


def _finalize(d, prefix):
    entry = d.get(prefix, {})
    n = entry.get('count', 0)
    if n == 0:
        return {f'{prefix}_promedio': None, f'{prefix}_max': None,
                f'{prefix}_min': None,      f'{prefix}_std': None}
    mean = entry['sum'] / n
    var  = max(0.0, entry['sum_sq'] / n - mean**2)
    return {
        f'{prefix}_promedio': round(mean, 4),
        f'{prefix}_max':      round(entry['max'], 4),
        f'{prefix}_min':      round(entry['min'], 4),
        f'{prefix}_std':      round(var**0.5, 4),
    }


# ── STAC search ───────────────────────────────────────────────────────────────
def buscar_tiles(client, bbox, fecha, max_retries=3):
    inicio = fecha.strftime('%Y-%m-%dT00:00:00Z')
    fin    = fecha.strftime('%Y-%m-%dT23:59:59Z')

    items = []
    for intento in range(max_retries):
        try:
            search = client.search(
                collections=['sentinel-2-l2a'],
                bbox=bbox,
                datetime=f"{inicio}/{fin}",
                query={"eo:cloud_cover": {"lt": CLOUD_MAX}},
                limit=50,
            )
            items = list(search.items())
            log.info(f"STAC: {len(items)} item(s) found")
            break
        except Exception as e:
            if intento < max_retries - 1:
                log.warning(f"STAC retry {intento+1}/{max_retries}: {e}")
                time.sleep(5)
            else:
                log.error(f"STAC failed after {max_retries} attempts: {e}")
                return []

    if not items:
        return []

    best = {}
    for item in items:
        tile_id = item.id.split('_')[1]
        nubes   = item.properties.get('eo:cloud_cover', 100)
        if tile_id not in best or nubes < best[tile_id].properties.get('eo:cloud_cover', 100):
            best[tile_id] = item

    for tile_id, item in best.items():
        log.info(f"Tile selected: {tile_id} — cloud cover: {item.properties.get('eo:cloud_cover', '?'):.1f}%")

    return list(best.values())


# ── Index computation per tile ────────────────────────────────────────────────
def calcular_indices(gdf, items):
    processed_indices = set()
    lot_data = {}

    for item in items:
        tile_id = item.id.split('_')[1]
        missing = [k for k in REQUIRED_ASSETS if k not in item.assets]
        if missing:
            log.warning(f"Tile {tile_id}: missing assets {missing}. Skipping.")
            continue

        try:
            nir_src  = rasterio.open(item.assets[NIR_KEY].href)
            red_src  = rasterio.open(item.assets[RED_KEY].href)
            sw_src   = rasterio.open(item.assets[SWIR16_KEY].href)
            grn_src  = rasterio.open(item.assets[GREEN_KEY].href)
            re1_src  = rasterio.open(item.assets[REDEDGE1_KEY].href)
            n08_src  = rasterio.open(item.assets[NIR08_KEY].href)
        except Exception as e:
            log.error(f"Could not open tile {tile_id}: {e}")
            continue

        with nir_src, red_src, sw_src, grn_src, re1_src, n08_src:
            gdf_r = gdf.to_crs(nir_src.crs)

            # Use the STAC item's actual data footprint (not raster bbox) to filter lots.
            # raster bbox can extend into nodata zones at tile edges, causing valid lots
            # to map to all-zero pixels when read as part of a large window.
            from shapely.geometry import shape as _shp
            tile_footprint = gpd.GeoSeries(
                [_shp(item.geometry)], crs='EPSG:4326'
            ).to_crs(nir_src.crs).iloc[0]

            lotes_en_tile = gdf_r[gdf_r.intersects(tile_footprint)]

            if lotes_en_tile.empty:
                log.info(f"Tile {tile_id}: no lots within extent. Skipping.")
                continue

            lotes_new = lotes_en_tile[~lotes_en_tile.index.isin(processed_indices)]
            processed_indices.update(lotes_new.index)

            if lotes_new.empty:
                log.info(f"Tile {tile_id}: all lots already processed. Skipping.")
                continue

            log.info(f"Tile {tile_id}: {len(lotes_new)} new polygon(s)")

            # Clip read window to tile's actual data footprint to avoid nodata edges
            from shapely.geometry import box as _box
            lots_box    = _box(*lotes_new.total_bounds)
            clipped     = lots_box.intersection(tile_footprint)
            minx, miny, maxx, maxy = clipped.bounds

            try:
                t0 = time.time()

                nir_win = window_from_bounds(minx, miny, maxx, maxy, nir_src.transform)
                nir_arr = nir_src.read(1, window=nir_win)
                h, w    = nir_arr.shape
                nir_transform = nir_src.window_transform(nir_win)

                def _read_resampled(src, win_bounds):
                    win = window_from_bounds(*win_bounds, src.transform)
                    return src.read(1, window=win, out_shape=(h, w), resampling=Resampling.bilinear)

                bounds    = (minx, miny, maxx, maxy)
                red_arr   = _read_resampled(red_src, bounds)
                sw_arr    = _read_resampled(sw_src,  bounds)
                grn_arr   = _read_resampled(grn_src, bounds)
                re1_arr   = _read_resampled(re1_src, bounds)
                n08_arr   = _read_resampled(n08_src, bounds)

                log.info(f"Tile {tile_id}: bands read in {time.time()-t0:.1f}s — shape {nir_arr.shape}")
            except Exception as e:
                log.error(f"Could not read bands for tile {tile_id}: {e}")
                continue

            evi2_arr   = _evi2(nir_arr, red_arr)
            lswi_arr   = _ratio(nir_arr, sw_arr)
            gndvi_arr  = _ratio(nir_arr, grn_arr)
            ndre_arr   = _ratio(nir_arr, re1_arr)
            ndvire_arr = _ratio(n08_arr, re1_arr)
            cire_arr   = _cire(n08_arr, re1_arr)

            geoms = lotes_new.geometry.tolist()
            t0    = time.time()

            def _zs(arr):
                return zonal_stats(geoms, arr, affine=nir_transform,
                                   stats=['count', 'mean', 'max', 'min', 'std'], nodata=np.nan)

            stats = {
                'evi2':   _zs(evi2_arr),
                'lswi':   _zs(lswi_arr),
                'gndvi':  _zs(gndvi_arr),
                'ndre':   _zs(ndre_arr),
                'ndvire': _zs(ndvire_arr),
                'cire':   _zs(cire_arr),
            }
            log.info(f"Tile {tile_id}: zonal stats in {time.time()-t0:.1f}s")

            for i, (idx, fila) in enumerate(lotes_new.iterrows()):
                cod_cg = fila.get(LOTE_FIELD, str(idx))
                for name in INDICES:
                    _accumulate(lot_data, name, cod_cg, stats[name][i], item.id)

    resultados = []
    for cod_cg, d in lot_data.items():
        row = {'lote': cod_cg, 'imagen_id': d.get('imagen_id', '')}
        for name in INDICES:
            row.update(_finalize(d, name))
        resultados.append(row)

    return resultados


# ── Main ──────────────────────────────────────────────────────────────────────
if __name__ == '__main__':

    if not SHP_PATH:
        log.error("SHP_PATH environment variable not set. Exiting.")
        sys.exit(1)
    if not S3_BUCKET:
        log.error("S3_BUCKET environment variable not set. Exiting.")
        sys.exit(1)

    WORK_DIR.mkdir(parents=True, exist_ok=True)
    t_inicio = time.time()

    shp_s3_key    = SHP_PATH.replace(f"s3://{S3_BUCKET}/", "")
    shp_stem      = Path(shp_s3_key).stem
    shp_prefix    = shp_s3_key.rsplit("/", 1)[0] + "/"
    campaign_year = shp_stem   # "2019-2020"

    log.info(f"=== Starting VI: {campaign_year} ===")
    log_metrics("start")

    s3 = boto3.client('s3')
    log.info(f"Downloading shapefile companions from S3: {shp_prefix}{shp_stem}.*")
    objects = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=shp_prefix)
    for obj in objects.get('Contents', []):
        key = obj['Key']
        if Path(key).stem == shp_stem:
            local_path = WORK_DIR / Path(key).name
            s3.download_file(S3_BUCKET, key, str(local_path))
            log.info(f"  Downloaded: {Path(key).name}")

    shp = WORK_DIR / f"{shp_stem}.shp"
    if not shp.exists():
        log.error(f"Shapefile not found after download: {shp}")
        sys.exit(1)

    if TARGET_DATE:
        fecha    = datetime.strptime(TARGET_DATE, '%Y-%m-%d')
        date_tag = TARGET_DATE.replace('-', '')
    else:
        match = re.search(r'(\d{8})', shp.stem)
        if not match:
            log.error(f"TARGET_DATE not set and no date found in filename: {shp.name}")
            sys.exit(1)
        fecha    = datetime.strptime(match.group(1), '%Y%m%d')
        date_tag = match.group(1)

    fecha_str = fecha.strftime('%Y-%m-%d')
    log.info(f"Date: {fecha_str}")

    gdf = gpd.read_file(str(shp))
    gdf = gdf.set_crs(epsg=32615, allow_override=True)
    log.info(f"Lots: {len(gdf)}")

    bbox   = list(gdf.to_crs(epsg=4326).total_bounds)
    client = Client.open(STAC_URL)
    items  = buscar_tiles(client, bbox, fecha)

    if not items:
        log.warning(f"No imagery found for {fecha_str}. Exiting.")
        sys.exit(0)

    log.info(f"Tiles to process: {[i.id.split('_')[1] for i in items]}")

    log_metrics("before-compute")
    resultados = calcular_indices(gdf, items)
    log_metrics("after-compute")

    for r in resultados:
        r['fecha'] = fecha_str

    parquet_path = WORK_DIR / f"{date_tag}_indices_vi.parquet"
    df = pd.DataFrame(resultados, columns=COLS)
    df.to_parquet(str(parquet_path), index=False)

    con_valor = sum(1 for r in resultados if r.get('evi2_promedio') is not None)
    s3_key    = f"{S3_PREFIX}/{campaign_year}/{date_tag}_indices_vi.parquet"
    s3_upload(parquet_path, s3_key)

    elapsed = time.time() - t_inicio
    log_metrics("done")
    log.info(f"=== Done: {con_valor}/{len(gdf)} lots with EVI2 — {elapsed:.1f}s ===")
