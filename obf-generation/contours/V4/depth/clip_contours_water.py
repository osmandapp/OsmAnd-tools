#!/usr/bin/env python3
"""Cut contour lines by a water outline, keeping only the part inside the water.

    clip_contours_water.py CONTOURS.gpkg WATER.gpkg OUTPUT.gpkg [--layer contours] [--water-layer water]

`ogr2ogr -clipsrc` intersects every line with the whole multi-polygon and takes tens of minutes on a
Great Lakes shoreline: 68 418 lines stayed at 11 MB of a 33 MB output after 16 minutes. Most lines
are entirely inside or entirely outside the water, and a prepared geometry answers contains and
intersects for the whole layer in under a second; only the lines that cross the shore need a real
intersection. The output keeps every attribute and the layer name of the input.
"""
import argparse
import time

import geopandas as gpd
import pandas as pd
import shapely
from shapely import get_parts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('contours')
    ap.add_argument('water')
    ap.add_argument('output')
    ap.add_argument('--layer', default='contours')
    ap.add_argument('--water-layer', default='water')
    ap.add_argument('--lake', help='only the water polygons of this lake (the water layer needs a lake field)')
    args = ap.parse_args()

    t0 = time.time()
    cont = gpd.read_file(args.contours, layer=args.layer)
    water = gpd.read_file(args.water, layer=args.water_layer)
    if args.lake is not None:
        water = water[water['lake'] == args.lake]
        if not len(water):
            raise SystemExit('%s: no water polygons of lake %s' % (args.water, args.lake))
    if cont.crs is not None and water.crs is not None and cont.crs != water.crs:
        water = water.to_crs(cont.crs)
    wu = shapely.union_all(water.geometry.values)
    shapely.prepare(wu)

    geoms = cont.geometry.values
    inside = shapely.contains(wu, geoms)
    crossing = shapely.intersects(wu, geoms) & ~inside

    kept = cont[inside].copy()
    clipped = cont[crossing].copy()
    if len(clipped):
        clipped['geometry'] = shapely.intersection(wu, clipped.geometry.values)
        clipped = clipped.explode(index_parts=False)
        clipped = clipped[clipped.geometry.notna() & ~clipped.geometry.is_empty]
        clipped = clipped[clipped.geometry.geom_type.isin(('LineString', 'LinearRing'))]
    out = gpd.GeoDataFrame(pd.concat([kept, clipped], ignore_index=True),
                           geometry='geometry', crs=cont.crs)
    out.to_file(args.output, layer=args.layer, driver='GPKG')

    print('%s: %d lines in, %d inside, %d crossing, %d written (%.1f s)'
          % (args.output, len(cont), int(inside.sum()), int(crossing.sum()), len(out), time.time() - t0))


if __name__ == '__main__':
    main()
