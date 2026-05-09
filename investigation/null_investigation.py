# -*- coding: utf-8 -*-
"""
null_investigation.py — Investigate whether S2 null lots are due to tile
coverage gaps or a processing bug.

For each processed date, this script:
  1. Downloads the shapefile to get all lot geometries
  2. Downloads the output parquet to identify which lots are null
  3. Queries STAC for the actual tile footprints available on that date
  4. Spatially checks each null lot against tile footprints:
       - Null lot OUTSIDE all tiles  -> expected (no imagery)
       - Null lot INSIDE a tile      -> suspicious (bug candidate)

Usage:
    python null_investigation.py                  # uses defaults below
    python null_investigation.py --year 2025      # specific year folder
    python null_investigation.py --pipeline vi    # vi or ndvi (default: vi)
    python null_investigation.py --dates 20241102 20241104 20241107
"""

import argparse
import io
import tempfile
import warnings
from pathlib import Path

import boto3
import geopandas as gpd
import pandas as pd
from pystac_client import Client
from shapely.geometry import shape

warnings.filterwarnings('ignore')

# ── Config ────────────────────────────────────────────────────────────────────
S3_BUCKET  = "ndvi-extraction"
SHP_PREFIX = "shapefiles/BUFFER"
STAC_URL   = "https://earth-search.aws.element84.com/v1"
CHECK_COL  = {'vi': 'evi2_promedio', 'ndvi': 'ndvi_promedio'}


# ── S3 helpers ────────────────────────────────────────────────────────────────
def find_shapefile(s3, year_folder):
    resp = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=f"{SHP_PREFIX}/{year_folder}/")
    for obj in resp.get('Contents', []):
        if obj['Key'].endswith('.shp'):
            return obj['Key']
    raise FileNotFoundError(f"No shapefile found in {SHP_PREFIX}/{year_folder}/")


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
    gdf = gdf.set_crs(epsg=32615, allow_override=True).to_crs(epsg=4326)
    return gdf


def load_parquet(s3, campaign_year, date_tag, pipeline):
    suffix  = 'vi' if pipeline == 'vi' else 'ndvi'
    s3_key  = f"output/sentinel2/{pipeline}/{campaign_year}/{date_tag}_indices_{suffix}.parquet"
    buf     = io.BytesIO()
    try:
        s3.download_fileobj(S3_BUCKET, s3_key, buf)
        buf.seek(0)
        return pd.read_parquet(buf), s3_key
    except Exception as e:
        print(f"  Could not load parquet {s3_key}: {e}")
        return None, s3_key


# ── STAC: get tile footprints for a date ─────────────────────────────────────
def get_tile_footprints(bbox, date_str):
    """Returns a GeoDataFrame of tile polygons available on this date."""
    client = Client.open(STAC_URL)
    search = client.search(
        collections=['sentinel-2-l2a'],
        bbox=bbox,
        datetime=f"{date_str}T00:00:00Z/{date_str}T23:59:59Z",
        max_items=100,
    )
    tiles = []
    for item in search.items():
        tile_id    = item.id.split('_')[1] if '_' in item.id else item.id
        cloud      = item.properties.get('eo:cloud_cover', None)
        geom       = shape(item.geometry)
        tiles.append({'tile_id': tile_id, 'cloud_pct': cloud, 'geometry': geom})

    if not tiles:
        return gpd.GeoDataFrame(columns=['tile_id', 'cloud_pct', 'geometry'],
                                crs='EPSG:4326')
    return gpd.GeoDataFrame(tiles, crs='EPSG:4326')


# ── Core investigation ────────────────────────────────────────────────────────
def investigate_date(gdf_lots, df_parquet, tiles_gdf, date_str, check_col):
    """
    For one date:
    - Identify null lots from parquet
    - Check whether null lots are inside or outside tile footprints
    Returns a summary dict and a detail DataFrame.
    """
    total_lots  = len(gdf_lots)
    n_tiles     = len(tiles_gdf)

    # Lots that appear in the parquet with a valid value
    valid_lotes = set(df_parquet[df_parquet[check_col].notna()]['lote'].astype(str))
    # Lots that appear in the parquet but are null
    null_lotes  = set(df_parquet[df_parquet[check_col].isna()]['lote'].astype(str))
    # Lots that don't appear in the parquet at all
    all_parquet_lotes = set(df_parquet['lote'].astype(str))
    lote_field  = gdf_lots.columns[gdf_lots.columns.str.upper() == 'COD_CG'][0] \
                  if any(gdf_lots.columns.str.upper() == 'COD_CG') \
                  else gdf_lots.columns[0]
    absent_lotes = set(gdf_lots[lote_field].astype(str)) - all_parquet_lotes

    print(f"\n  Lots in shapefile      : {total_lots}")
    print(f"  Lots in parquet        : {len(df_parquet)}  "
          f"(absent from parquet: {len(absent_lotes)})")
    print(f"  Valid lots             : {len(valid_lotes)}  "
          f"({len(valid_lotes)/total_lots*100:.1f}%)")
    print(f"  Null lots in parquet   : {len(null_lotes)}")
    print(f"  Tiles found in STAC    : {n_tiles}")

    if n_tiles > 0:
        for _, t in tiles_gdf.iterrows():
            print(f"    Tile {t['tile_id']}  cloud={t['cloud_pct']:.1f}%"
                  if t['cloud_pct'] is not None
                  else f"    Tile {t['tile_id']}  cloud=N/A")

    if n_tiles == 0 or (len(null_lotes) == 0 and len(absent_lotes) == 0):
        print("  Nothing to investigate.")
        return None

    # Spatial check: union of all tile footprints
    tile_union = tiles_gdf.geometry.union_all()

    # Check null lots
    null_gdf = gdf_lots[gdf_lots[lote_field].astype(str).isin(null_lotes)].copy()
    if not null_gdf.empty:
        null_gdf['inside_tile'] = null_gdf.geometry.intersects(tile_union)
        null_inside   = null_gdf['inside_tile'].sum()
        null_outside  = (~null_gdf['inside_tile']).sum()
    else:
        null_inside = null_outside = 0

    # Check absent lots (never appeared in parquet)
    absent_gdf = gdf_lots[gdf_lots[lote_field].astype(str).isin(absent_lotes)].copy()
    if not absent_gdf.empty:
        absent_gdf['inside_tile'] = absent_gdf.geometry.intersects(tile_union)
        absent_inside  = absent_gdf['inside_tile'].sum()
        absent_outside = (~absent_gdf['inside_tile']).sum()
    else:
        absent_inside = absent_outside = 0

    total_problem = len(null_lotes) + len(absent_lotes)

    print(f"\n  --- Null lots in parquet ({len(null_lotes)}) ---")
    if len(null_lotes) > 0:
        print(f"  Outside all tiles (expected) : {null_outside}  "
              f"({null_outside/len(null_lotes)*100:.1f}%)")
        print(f"  Inside a tile (suspicious)   : {null_inside}  "
              f"({null_inside/len(null_lotes)*100:.1f}%)")

    print(f"\n  --- Lots absent from parquet ({len(absent_lotes)}) ---")
    if len(absent_lotes) > 0:
        print(f"  Outside all tiles (expected) : {absent_outside}  "
              f"({absent_outside/len(absent_lotes)*100:.1f}%)")
        print(f"  Inside a tile (suspicious)   : {absent_inside}  "
              f"({absent_inside/len(absent_lotes)*100:.1f}%)")

    # Verdict
    total_suspicious = null_inside + absent_inside
    print(f"\n  VERDICT: {total_suspicious}/{total_problem} problematic lots "
          f"are inside a tile footprint", end="  ->  ")
    if total_problem == 0:
        print("Nothing to flag.")
    elif total_suspicious == 0:
        print("All nulls explained by tile coverage. No bug detected.")
    elif total_suspicious / total_problem < 0.05:
        print("< 5% inside tiles. Likely tile coverage, minor edge effects.")
    elif total_suspicious / total_problem < 0.20:
        print("5-20% inside tiles. Worth checking — possible edge/CRS issue.")
    else:
        print(">> HIGH: many nulls inside tiles. Likely a processing bug.")

    # Build detail rows
    rows = []
    for gdf_sub, label in [(null_gdf, 'null'), (absent_gdf, 'absent')]:
        if not gdf_sub.empty:
            for _, row in gdf_sub.iterrows():
                rows.append({
                    'date':         date_str,
                    'lote':         row[lote_field],
                    'status':       label,
                    'inside_tile':  row.get('inside_tile', False),
                    'flag':         'suspicious' if row.get('inside_tile') else 'expected',
                })
    return pd.DataFrame(rows) if rows else None


# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--year',     default='2025',
                        help='Year folder in shapefiles/BUFFER (default: 2025)')
    parser.add_argument('--pipeline', default='vi', choices=['vi', 'ndvi'],
                        help='Pipeline to investigate (default: vi)')
    parser.add_argument('--dates',    nargs='+', default=None,
                        help='Specific YYYYMMDD dates to check. Default: all found.')
    args = parser.parse_args()

    s3         = boto3.client('s3')
    check_col  = CHECK_COL[args.pipeline]

    # Find campaign year name from folder
    shp_key       = find_shapefile(s3, args.year)
    campaign_year = Path(shp_key).stem   # "2024-2025"

    print(f"Shapefile : {shp_key}")
    print(f"Campaign  : {campaign_year}")
    print(f"Pipeline  : {args.pipeline}  (checking column: {check_col})")
    print(f"\nDownloading shapefile...")
    gdf_lots = download_shapefile(s3, shp_key)
    bbox     = list(gdf_lots.total_bounds)
    print(f"Lots loaded: {len(gdf_lots)}  |  BBox: {[round(x,4) for x in bbox]}")

    # Find available parquet dates if not specified
    if args.dates:
        date_tags = args.dates
    else:
        prefix = f"output/sentinel2/{args.pipeline}/{campaign_year}/"
        resp   = s3.list_objects_v2(Bucket=S3_BUCKET, Prefix=prefix)
        date_tags = sorted([
            Path(obj['Key']).name[:8]
            for obj in resp.get('Contents', [])
            if obj['Key'].endswith('.parquet')
        ])
        print(f"\nFound {len(date_tags)} parquet(s): {date_tags}")

    all_details = []

    for date_tag in date_tags:
        date_str = f"{date_tag[:4]}-{date_tag[4:6]}-{date_tag[6:]}"
        print(f"\n{'='*55}")
        print(f"Date: {date_str}")

        df, s3_key = load_parquet(s3, campaign_year, date_tag, args.pipeline)
        if df is None:
            continue

        print(f"  Querying STAC for tile footprints...")
        tiles_gdf = get_tile_footprints(bbox, date_str)

        detail = investigate_date(gdf_lots, df, tiles_gdf, date_str, check_col)
        if detail is not None:
            all_details.append(detail)

    # Save combined detail CSV locally
    if all_details:
        combined = pd.concat(all_details, ignore_index=True)
        out_path = Path(__file__).parent / f"null_investigation_{args.year}_{args.pipeline}.csv"
        combined.to_csv(str(out_path), index=False)
        suspicious = combined[combined['flag'] == 'suspicious']
        print(f"\n{'='*55}")
        print(f"Summary: {len(suspicious)} suspicious lots across all dates")
        print(f"Detail saved -> {out_path}")


if __name__ == '__main__':
    main()
