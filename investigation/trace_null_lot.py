# -*- coding: utf-8 -*-
"""
trace_null_lot.py — Step-by-step trace of the pipeline for a specific lot
that has valid pixels but produces null in the parquet.

Replays the exact logic of process_vi.py for 2024-11-04, focusing on
lot 13-7777.13, to find where the null is introduced.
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
from rasterio.enums import Resampling
from shapely.geometry import box, shape
from pystac_client import Client

warnings.filterwarnings('ignore')

S3_BUCKET  = "ndvi-extraction"
STAC_URL   = "https://earth-search.aws.element84.com/v1"
DATE_STR   = "2024-11-04"
CAMPAIGN   = "2024-2025"
YEAR_FOLD  = "2025"
TARGET_LOT = "13-7777.13"


def download_shapefile(s3):
    resp    = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"shapefiles/BUFFER/{YEAR_FOLD}/")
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


def get_tiles(bbox):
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
        tiles.append({'item': item, 'tile_id': tile_id, 'cloud': cloud, 'geometry': geom})
    # Select best per tile_id (mirrors pipeline)
    best = {}
    for t in tiles:
        if t['tile_id'] not in best or t['cloud'] < best[t['tile_id']]['cloud']:
            best[t['tile_id']] = t
    return list(best.values())


def main():
    s3 = boto3.client('s3')

    print("=" * 60)
    print(f"Tracing lot: {TARGET_LOT}  |  Date: {DATE_STR}")
    print("=" * 60)

    print("\n[1] Loading shapefile...")
    gdf = download_shapefile(s3)
    gdf_wgs84 = gdf.to_crs(epsg=4326)
    bbox = list(gdf_wgs84.total_bounds)

    # Find the target lot
    lote_field = 'COD_CG' if 'COD_CG' in gdf.columns else gdf.columns[0]
    lot_row = gdf[gdf[lote_field] == TARGET_LOT]
    if lot_row.empty:
        print(f"Lot {TARGET_LOT} not found. Available sample: {gdf[lote_field].head(5).tolist()}")
        return

    lot_geom_utm  = lot_row.geometry.iloc[0]
    lot_geom_wgs  = gdf_wgs84[gdf_wgs84[lote_field] == TARGET_LOT].geometry.iloc[0]
    print(f"  Lot area: {lot_geom_utm.area:.0f} m²")
    print(f"  Lot bounds (WGS84): {[round(x,4) for x in lot_geom_wgs.bounds]}")

    print("\n[2] Fetching tiles...")
    tiles = get_tiles(bbox)
    tile_summary = [(t['tile_id'], str(round(t['cloud'], 1)) + '%') for t in tiles]
    print(f"  Selected tiles: {tile_summary}")

    # Which tiles intersect this lot?
    covering = [t for t in tiles if t['geometry'].intersects(lot_geom_wgs)]
    print(f"  Tiles intersecting lot: {[t['tile_id'] for t in covering]}")

    print("\n[3] Replaying pipeline tile loop with processed_indices tracking...")
    print()

    # This is the EXACT logic from process_vi.py calcular_indices()
    processed_indices = set()

    for t in tiles:
        item    = t['item']
        tile_id = t['tile_id']

        if 'nir' not in item.assets:
            print(f"  [{tile_id}] Missing NIR asset — skipping")
            continue

        nir_src = rasterio.open(item.assets['nir'].href)
        with nir_src:
            gdf_r         = gdf_wgs84.to_crs(nir_src.crs)
            extent_tile   = box(*nir_src.bounds)
            lotes_en_tile = gdf_r[gdf_r.intersects(extent_tile)]
            lotes_new     = lotes_en_tile[~lotes_en_tile.index.isin(processed_indices)]

            lot_in_tile    = TARGET_LOT in lotes_en_tile[lote_field].values
            lot_is_new     = TARGET_LOT in lotes_new[lote_field].values
            lot_idx        = gdf_r[gdf_r[lote_field] == TARGET_LOT].index.tolist()

            print(f"  [{tile_id}] cloud={t['cloud']:.1f}%")
            print(f"    Lots in tile extent : {len(lotes_en_tile)}")
            print(f"    Lots not yet seen   : {len(lotes_new)}")
            print(f"    Target lot in tile? : {lot_in_tile}")
            print(f"    Target lot is new?  : {lot_is_new}  "
                  f"(index already in processed_indices: {bool(lot_idx and lot_idx[0] in processed_indices)})")

            # --- KEY: processed_indices updated BEFORE computing stats ---
            processed_indices.update(lotes_new.index)

            if not lot_is_new:
                print(f"    >> SKIPPED — lot already claimed by a previous tile")
                print()
                continue

            if lotes_new.empty:
                print(f"    >> No new lots — skipping")
                print()
                continue

            # Read NIR for the lot
            lot_proj = gdf_r[gdf_r[lote_field] == TARGET_LOT]
            if lot_proj.empty:
                continue
            minx, miny, maxx, maxy = lot_proj.total_bounds
            win     = window_from_bounds(minx, miny, maxx, maxy, nir_src.transform)
            nir_arr = nir_src.read(1, window=win)

            print(f"    NIR array shape : {nir_arr.shape}  ({nir_arr.size} pixels)")
            print(f"    NIR zero pixels : {(nir_arr == 0).sum()}")
            print(f"    NIR > 0 pixels  : {(nir_arr > 0).sum()}")
            print(f"    NIR mean (all)  : {nir_arr.mean():.1f}")
            nir_mean_pos = f"{nir_arr[nir_arr > 0].mean():.1f}" if (nir_arr > 0).any() else 'N/A'
            print(f"    NIR mean (>0)   : {nir_mean_pos}")

            # Now compute EVI2 for the lot
            red_src = rasterio.open(item.assets['red'].href)
            with red_src:
                red_win = window_from_bounds(minx, miny, maxx, maxy, red_src.transform)
                red_arr = red_src.read(1, window=red_win,
                                       out_shape=nir_arr.shape,
                                       resampling=Resampling.bilinear)

            n = nir_arr.astype(float) / 10000.0
            r = red_arr.astype(float) / 10000.0
            with np.errstate(invalid='ignore', divide='ignore'):
                denom    = n + 2.4 * r + 1
                evi2_arr = np.where((n > 0) & (r > 0) & (denom != 0),
                                    2.5 * (n - r) / denom, np.nan)

            valid_evi2 = evi2_arr[~np.isnan(evi2_arr)]
            print(f"    EVI2 valid pixels : {len(valid_evi2)} / {evi2_arr.size}")
            if len(valid_evi2) > 0:
                print(f"    EVI2 mean         : {valid_evi2.mean():.4f}")
                print(f"    EVI2 range        : {valid_evi2.min():.4f} to {valid_evi2.max():.4f}")

            # Replicate the pipeline's zonal stats using rasterio.mask directly
            # This avoids rasterstats/fiona dependency
            import rasterio.mask as rmask
            nir_transform = nir_src.window_transform(win)

            # --- Pipeline approach: large array covering ALL lots, lot geometry in tile CRS ---
            # The pipeline reads nir_arr over ALL lots' total_bounds, then runs
            # zonal_stats on each lot geometry against that large array.
            # We replicate this to see what the lot's pixels actually look like
            # inside the full array.
            full_bounds = lotes_en_tile.total_bounds
            full_win    = window_from_bounds(*full_bounds, nir_src.transform)
            nir_full    = nir_src.read(1, window=full_win)
            full_transform = nir_src.window_transform(full_win)

            print(f"    Full tile array shape : {nir_full.shape}  "
                  f"({nir_full.size} px, covers {len(lotes_en_tile)} lots)")

            # Mask just our lot from the full array
            try:
                masked, _ = rmask.mask(
                    rasterio.open(item.assets['nir'].href),
                    [lot_proj.geometry.iloc[0].__geo_interface__],
                    crop=True, nodata=0
                )
                lot_px_in_full = masked[0]
                print(f"    Lot pixels (rasterio.mask crop=True):")
                print(f"      shape={lot_px_in_full.shape}  "
                      f"zero={( lot_px_in_full==0).sum()}  "
                      f"positive={(lot_px_in_full>0).sum()}")
            except Exception as e:
                print(f"    rasterio.mask failed: {e}")

            # Manual zonal check: find which pixels of the full array fall in the lot
            from rasterio.features import geometry_mask
            lot_mask = geometry_mask(
                [lot_proj.geometry.iloc[0].__geo_interface__],
                transform=full_transform,
                invert=True,
                out_shape=nir_full.shape,
            )
            lot_pixels_in_full = nir_full[lot_mask]
            print(f"    Pixels in lot (geometry_mask on full array):")
            print(f"      count={lot_pixels_in_full.size}  "
                  f"zero={(lot_pixels_in_full==0).sum()}  "
                  f"positive={(lot_pixels_in_full>0).sum()}")

            if lot_pixels_in_full.size == 0:
                print(f"    >> ZERO pixels found in full array — THIS is the bug.")
                print(f"       Geometry mismatch between lot CRS and array transform.")
            elif (lot_pixels_in_full > 0).sum() == 0:
                print(f"    >> Pixels found but all zero in full array.")
                print(f"       Lot position in array is correct but values are masked.")
            else:
                print(f"    >> Pixels found and valid in full array — zonal_stats should work.")

        print()

    print("\n[4] Conclusion:")
    print(f"  Check above: was the lot claimed by the FIRST tile it appeared in,")
    print(f"  even if that tile produced null/zero stats?")
    print(f"  If yes -> the processed_indices logic is the bug.")


if __name__ == '__main__':
    main()
