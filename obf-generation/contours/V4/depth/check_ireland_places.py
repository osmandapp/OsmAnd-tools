#!/usr/bin/env python3
"""Check the drying banks of Dublin Bay in the built Ireland depth OBF.

    check_ireland_places.py OBF [--map-creator DIR] [--keep DIR] [--verbose]

The EMODnet base of Ireland stores the intertidal drying banks as positive heights (up to
+5 m), but it is first in GRID and the interpolated shore fill is last, so the fill masks the
drying banks and they stay in the 0-2 m band. With the base after the fill (real data over
interpolated cells) the 0 m line reaches the bands, the banks become areatype=-1, and the
0-2 m band around them must stay continuous.

- Sandymount, Booterstown, North Bull and Rogerstown estuary: the drying points listed below
  are positive in `src/ireland/fill/ireland_emodnet_base.vrt` and must be areatype=-1;
- the water points between the bank and the open water stay in the 0-2 m band (areatype=0);
- every area object of the dump is a valid polygon with rings of at least 4 points, otherwise
  the renderer drops it (the same check as in check_france_places.py).

Exits with 1 when a check fails.
"""
import argparse
import os
import shutil
import sys
import tempfile

from check_france_places import area_objects, count_tag, covers, dump, read_osm

# name, west, north, east, south (the order of inspector.sh -bbox), zoom
PLACES = (
    ('sandymount', -6.22, 53.35, -6.17, 53.31, 16),
    ('booterstown', -6.22, 53.33, -6.17, 53.29, 16),
    ('bull', -6.20, 53.40, -6.10, 53.34, 16),
    ('rogerstown', -6.13, 53.53, -6.07, 53.48, 16),
)

# place: (lon, lat, expected areatype)
POINTS = {
    'sandymount': (
        (-6.196771, 53.332813, '-1'),
        (-6.190521, 53.335938, '-1'),
        (-6.1915, 53.3310, '0'),
        (-6.1865, 53.3340, '0'),
    ),
    'booterstown': (
        (-6.203438, 53.319479, '-1'),
        (-6.197188, 53.313229, '-1'),
        (-6.1995, 53.3190, '0'),
        (-6.1910, 53.3140, '0'),
    ),
    'bull': (
        (-6.148229, 53.376979, '-1'),
        (-6.1465, 53.3770, '0'),
    ),
    'rogerstown': (
        (-6.100521, 53.511771, '-1'),
        (-6.109896, 53.500312, '-1'),
        (-6.0985, 53.5115, '0'),
        (-6.1005, 53.5015, '0'),
    ),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('obf', help='Ireland_contours.depth.obf')
    parser.add_argument('--map-creator', default=os.path.expanduser('~/utilites/OsmAndMapCreator-main'),
                        help='unzipped OsmAndMapCreator with inspector.sh')
    parser.add_argument('--keep', help='keep the OSM dumps in this directory')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args()

    inspector = os.path.join(args.map_creator, 'inspector.sh')
    if not os.path.isfile(inspector):
        sys.exit('inspector.sh not found in %s' % args.map_creator)
    out_dir = args.keep or tempfile.mkdtemp(prefix='ireland_places.')
    os.makedirs(out_dir, exist_ok=True)
    failed = 0

    def ok(msg):
        print('OK   %s' % msg)

    def warn(msg):
        print('WARN %s' % msg)

    def fail(msg):
        nonlocal failed
        failed += 1
        print('FAIL %s' % msg)

    try:
        for name, w, n, e, s, zoom in PLACES:
            osm = dump(args.obf, inspector, name, w, n, e, s, zoom, out_dir)
            nodes, node_tags, ways, rels = read_osm(osm)
            objects = area_objects(nodes, ways, rels)
            for at, _, problem in objects:
                if problem:
                    if 'Self-intersection' in problem:
                        warn('%s: areatype=%s, %s (dump precision)' % (name, at, problem[:80]))
                    else:
                        fail('%s: areatype=%s, %s' % (name, at, problem[:120]))
            if args.verbose:
                print('     %s: %d areas, %d contours, %d soundings' % (
                    name, len(objects), count_tag([t for _, t in ways.values()], 'contourtype'),
                    count_tag(list(node_tags.values()), 'depth')))
            for lon, lat, cls in POINTS.get(name, ()):
                hit = covers(objects, lon, lat)
                if cls in hit:
                    ok('%s: %.6f/%.6f is areatype=%s' % (name, lon, lat, cls))
                else:
                    fail('%s: %.6f/%.6f has %s, expected areatype=%s' % (
                        name, lon, lat, ','.join(sorted(hit)) or 'no band', cls))
    finally:
        if not args.keep:
            shutil.rmtree(out_dir, ignore_errors=True)

    if failed:
        sys.exit('%d check(s) failed' % failed)
    print('all checks passed')


if __name__ == '__main__':
    main()
