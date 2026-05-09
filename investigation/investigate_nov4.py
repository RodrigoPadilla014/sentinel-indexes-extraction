# -*- coding: utf-8 -*-
"""
investigate_nov4.py — Deep dive into why 89% of lots are null on 2024-11-04
despite being inside tile footprints.

Investigates three hypotheses:
  H1: Cloud masking — SCL layer marks pixels as cloud → band values = 0 → fails (>0) check
  H2: Tile selection bug — wrong tile selected, best tile doesn't actually cover the lot
  H3: Lot size — lots are too small to contain a single 10m pixel

Steps:
  1. Identify which tiles were actually selected by the pipeline (best cloud per tile_id)
  2. Take a sample of suspicious lots (inside tile footprint but null)
  3. For each: open the raster, read raw band values + SCL band
  4. Report pixel statistics per lot
"""

import io
import tempfile
import warnings
from pathlib import Path

import boto3
import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.windows import from_bounds as window_from_bounds
from shapely.geometry import shape
from pystac_client import Client

warnings.filterwarnings('ignore')

S3_BUCKET  = "ndvi-extraction"
STAC_URL   = "https://earth-search.aws.element84.com/v1"
DATE_STR   = "2024-11-04"
DATE_TAG   = "20241104"
YEAR_FOLD  = "2025"
CAMPAIGN   = "2024-2025"
SAMPLE_N   = 10   # lots to inspect in detail


# ── Helpers ───────────────────────────────────────────────────────────────────
def download_shapefile(s3, year_folder):
    resp = s3.list_objects_v2(Bucket=S3_BUCKET,
                               Prefix=f"shapefiles/BUFFER/{year_folder}/")
    shp_key = next(o['Key'] for o in resp['Contents'] if o['Key'].endswith('.shp'))
    stem    = Path(shp_key).stem
    prefix  = shp_key.rsplit('/', 1)[0] + '/'
    tmp     = tempfile.mkdtemp()
    resp2   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
    for obj in resp2['Contents']:
        if Path(obj['Key']).stem == stem:
            s3.download_file(S3_BUCKET, obj['Key'], str(Path(tmp) / Path(obj['Key']).name))
    gdf = gpd.read_file(str(Path(tmp) / f"{stem}.shp"))
    return gdf.set_crs(epsg=32615, allow_override=True)


def load_parquet(s3):
    key = f"output/sentinel2/vi/{CAMPAIGN}/{DATE_TAG}_indices_vi.parquet"
    buf = io.BytesIO()
    s3.download_fileobj(S3_BUCKET, key, buf)
    buf.seek(0)
    return pd.read_parquet(buf)


def get_all_tiles(bbox):
    client = Client.open(STAC_URL)
    search = client.search(
        collections=['sentinel-2-l2a'],
        bbox=bbox,
        datetime=f"{DATE_STR}T00:00:00Z/{DATE_STR}T23:59:59Z",
        max_items=100,
    )
    tiles = []
    for item in search.items():
        tile_id = item.id.split('_')[1] if '_' in item.id else item.id
        cloud   = item.properties.get('eo:cloud_cover', 999)
        geom    = shape(item.geometry)
        tiles.append({
            'item':     item,
            'tile_id':  tile_id,
            'cloud':    cloud,
            'geometry': geom,
        })
    return tiles


def select_best_tiles(tiles):
    """Mirrors the pipeline's tile selection: lowest cloud per tile_id."""
    best = {}
    for t in tiles:
        tid = t['tile_id']
        if tid not in best or t['cloud'] < best[tid]['cloud']:
            best[tid] = t
    return list(best.values())


def read_lot_pixels(item, lot_geom_wgs84, band_key='nir'):
    """Open a STAC band and read raw pixel values over a lot geometry."""
    try:
        src = rasterio.open(item.assets[band_key].href)
    except Exception as e:
        return None, str(e)

    with src:
        lot_proj = gpd.GeoSeries([lot_geom_wgs84], crs='EPSG:4326') \
                      .to_crs(src.crs).iloc[0]
        minx, miny, maxx, maxy = lot_proj.bounds
        try:
            win = window_from_bounds(minx, miny, maxx, maxy, src.transform)
            arr = src.read(1, window=win)
        except Exception as e:
            return None, str(e)

    return arr, None


def check_scl(item, lot_geom_wgs84):
    """Read SCL (Scene Classification Layer) values over the lot."""
    if 'scl' not in item.assets:
        return None, "SCL band not available"
    try:
        src = rasterio.open(item.assets['scl'].href)
    except Exception as e:
        return None, str(e)

    with src:
        lot_proj = gpd.GeoSeries([lot_geom_wgs84], crs='EPSG:4326') \
                      .to_crs(src.crs).iloc[0]
        minx, miny, maxx, maxy = lot_proj.bounds
        try:
            win = window_from_bounds(minx, miny, maxx, maxy, src.transform)
            arr = src.read(1, window=win)
        except Exception as e:
            return None, str(e)
    return arr, None


# SCL class meanings
SCL_CLASSES = {
    0: 'no_data', 1: 'saturated', 2: 'dark_shadow', 3: 'cloud_shadow',
    4: 'vegetation', 5: 'bare_soil', 6: 'water', 7: 'cloud_low',
    8: 'cloud_med', 9: 'cloud_high', 10: 'thin_cirrus', 11: 'snow',
}


# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    s3 = boto3.client('s3')

    print("=" * 60)
    print(f"Deep investigation: {DATE_STR}")
    print("=" * 60)

    # Load data
    print("\n[1] Loading shapefile and parquet...")
    gdf = download_shapefile(s3, YEAR_FOLD)
    df  = load_parquet(s3)

    lote_field = 'COD_CG' if 'COD_CG' in gdf.columns else gdf.columns[0]
    gdf_wgs84  = gdf.to_crs(epsg=4326)
    bbox       = list(gdf_wgs84.total_bounds)

    # Tile selection
    print("\n[2] Fetching all tiles and applying pipeline selection logic...")
    all_tiles  = get_all_tiles(bbox)
    best_tiles = select_best_tiles(all_tiles)

    print(f"\n  All tiles ({len(all_tiles)}):")
    for t in sorted(all_tiles, key=lambda x: (x['tile_id'], x['cloud'])):
        print(f"    {t['tile_id']}  cloud={t['cloud']:.1f}%")

    print(f"\n  Selected tiles ({len(best_tiles)}) — pipeline picks lowest cloud per tile_id:")
    for t in sorted(best_tiles, key=lambda x: x['cloud']):
        print(f"    {t['tile_id']}  cloud={t['cloud']:.1f}%")

    # Identify suspicious lots
    print("\n[3] Identifying null lots inside tile footprints...")
    null_lotes = set(df[df['evi2_promedio'].isna()]['lote'].astype(str))
    gdf_null   = gdf_wgs84[gdf_wgs84[lote_field].astype(str).isin(null_lotes)].copy()

    from shapely.ops import unary_union
    tile_union   = unary_union([t['geometry'] for t in best_tiles])
    gdf_null['inside'] = gdf_null.geometry.intersects(tile_union)
    gdf_suspicious = gdf_null[gdf_null['inside']].copy()

    print(f"  Null lots          : {len(null_lotes)}")
    print(f"  Inside best tiles  : {len(gdf_suspicious)}")

    # Sample suspicious lots
    sample = gdf_suspicious.sample(min(SAMPLE_N, len(gdf_suspicious)), random_state=42)

    # Per-lot pixel investigation
    print(f"\n[4] Reading raw pixel values for {len(sample)} sample lots...\n")

    results = []
    for _, lot_row in sample.iterrows():
        lot_id   = lot_row[lote_field]
        lot_geom = lot_row.geometry
        lot_area = gdf[gdf[lote_field] == lot_id].geometry.area.iloc[0]  # in m² (UTM)

        # Find which tile covers this lot best
        covering = [t for t in best_tiles if t['geometry'].intersects(lot_geom)]
        if not covering:
            results.append({'lote': lot_id, 'area_m2': lot_area,
                             'finding': 'No tile actually covers this lot'})
            continue

        best_for_lot = min(covering, key=lambda x: x['cloud'])
        item = best_for_lot['item']

        # Read NIR band
        nir_arr, err = read_lot_pixels(item, lot_geom, band_key='nir')
        if err:
            results.append({'lote': lot_id, 'area_m2': lot_area, 'finding': f'Read error: {err}'})
            continue

        n_pixels    = nir_arr.size
        n_zero      = (nir_arr == 0).sum()
        n_positive  = (nir_arr > 0).sum()
        nir_mean    = nir_arr[nir_arr > 0].mean() if n_positive > 0 else 0

        # Read SCL
        scl_arr, scl_err = check_scl(item, lot_geom)
        scl_summary = {}
        if scl_arr is not None and scl_arr.size > 0:
            unique, counts = np.unique(scl_arr, return_counts=True)
            scl_summary = {SCL_CLASSES.get(int(v), str(v)): int(c)
                           for v, c in zip(unique, counts)}

        # Determine finding
        if n_pixels == 0:
            finding = 'Empty window — lot smaller than one pixel'
        elif n_zero == n_pixels:
            finding = 'All pixels are zero (no-data / cloud-masked)'
        elif n_positive / n_pixels < 0.5:
            finding = f'Mostly zero: {n_zero}/{n_pixels} px zero'
        else:
            finding = f'Has data: {n_positive}/{n_pixels} px positive, NIR mean={nir_mean:.0f}'

        results.append({
            'lote':          lot_id,
            'area_m2':       round(lot_area),
            'tile':          best_for_lot['tile_id'],
            'tile_cloud':    best_for_lot['cloud'],
            'n_pixels':      n_pixels,
            'n_zero':        int(n_zero),
            'n_positive':    int(n_positive),
            'nir_mean':      round(nir_mean, 1),
            'scl':           scl_summary,
            'finding':       finding,
        })

        print(f"  Lot {lot_id}  area={lot_area:.0f}m2  tile={best_for_lot['tile_id']}  "
              f"cloud={best_for_lot['cloud']:.1f}%")
        print(f"    Pixels: total={n_pixels}  zero={n_zero}  positive={n_positive}  "
              f"NIR_mean={nir_mean:.0f}")
        if scl_summary:
            scl_str = '  '.join(f"{k}={v}" for k, v in scl_summary.items())
            print(f"    SCL: {scl_str}")
        print(f"    >> {finding}")

    # Summary
    print(f"\n[5] Summary across {len(results)} sampled lots:")
    findings = pd.Series([r['finding'] for r in results]).value_counts()
    for finding, count in findings.items():
        print(f"  {count}x  {finding}")

    areas = [r['area_m2'] for r in results if 'area_m2' in r]
    if areas:
        print(f"\n  Lot area range: {min(areas):,} – {max(areas):,} m²")
        print(f"  Median area   : {sorted(areas)[len(areas)//2]:,} m²")
        print(f"  (One 10m pixel = 100 m². Lots < 100m² will always be empty.)")

    # Save results
    out_path = Path(__file__).parent / "nov4_investigation.csv"
    pd.DataFrame(results).to_csv(str(out_path), index=False)
    print(f"\nResults saved -> {out_path}")


if __name__ == '__main__':
    main()
