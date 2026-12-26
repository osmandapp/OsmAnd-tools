#!/usr/bin/env python3
"""Depth-area polygons for the three shallow classes of a depth grid.

    depth_class_fill.py SOURCE OUTPUT.gpkg --bbox W S E N --cell DEG

The grid is warped to the box at CELL degrees and every cell is classified like the style colours
depth areas: 0 for 0-2 m, 2 for 2-5 m, 5 for 5-10 m. Deeper water and land are left empty. The
classes are polygonized as they are, without the cumulative bands of gdal_contour and without the
GEOS difference of depth_areas_osm.py --nested: on the Baltic that difference took hours.
"""
import argparse
import os

import numpy as np
from osgeo import gdal, ogr, osr

gdal.UseExceptions()

parser = argparse.ArgumentParser()
parser.add_argument('source')
parser.add_argument('output')
parser.add_argument('--bbox', nargs=4, type=float, required=True, metavar=('W', 'S', 'E', 'N'))
parser.add_argument('--cell', type=float, required=True, help='degrees')
args = parser.parse_args()

w, s, e, n = args.bbox
ds = gdal.Warp('/vsimem/depth_class_fill.tif', args.source, format='MEM',
               outputBounds=[w, s, e, n], xRes=args.cell, yRes=args.cell,
               resampleAlg='average', srcNodata=float('nan'), dstNodata=float('nan'))
band = ds.GetRasterBand(1)
depth = band.ReadAsArray()
valid = np.isfinite(depth) & (depth < 0)
classes = np.full(depth.shape, 255, dtype=np.uint8)
classes[valid & (depth >= -2)] = 0
classes[valid & (depth < -2) & (depth >= -5)] = 2
classes[valid & (depth < -5) & (depth >= -10)] = 5

mem = gdal.GetDriverByName('GTiff').Create('/vsimem/classes.tif', depth.shape[1], depth.shape[0], 1, gdal.GDT_Byte)
mem.SetGeoTransform(ds.GetGeoTransform())
mem.SetProjection(ds.GetProjection())
mem.GetRasterBand(1).WriteArray(classes)
mem.GetRasterBand(1).SetNoDataValue(255)
mem = None

src = gdal.Open('/vsimem/classes.tif')
srcband = src.GetRasterBand(1)
if os.path.exists(args.output):
    os.remove(args.output)
srs = osr.SpatialReference()
srs.ImportFromEPSG(4326)
out = ogr.GetDriverByName('GPKG').CreateDataSource(args.output)
layer = out.CreateLayer('areas', srs, ogr.wkbPolygon)
layer.CreateField(ogr.FieldDefn('mindepth', ogr.OFTReal))
gdal.Polygonize(srcband, srcband.GetMaskBand(), layer, 0, [], callback=None)
out = None
src = None
print('depth class areas: %s' % args.output)
