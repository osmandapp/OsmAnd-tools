#!/usr/bin/env python3
"""Check the places of the Europe depth map complaints in the built OBF.

    check_europe_places.py OBF [--map-creator DIR] [--keep DIR] [--verbose]

- 49.205734/-1.6146076 (Baie de Saint-Germain-sur-Ay, the French coast outside the SHOM
  surveys): the point is 0-2 m (areatype=0). EMODnet has land (positive) cells in the
  intertidal zone, so the last negative depth is 2.7 km from the point; the shore fill
  must reach it, otherwise the band is missing and the map shows plain sea colour there.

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
    ('st-germain', -1.6250, 49.2110, -1.6040, 49.2000, 16),
)

# place: (lon, lat, expected areatype)
POINTS = {
    'st-germain': (
        (-1.6146076, 49.205734, '0'),
    ),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('obf', help='Europe_contours.depth.obf')
    parser.add_argument('--map-creator', default=os.path.expanduser('~/utilites/OsmAndMapCreator-main'),
                        help='unzipped OsmAndMapCreator with inspector.sh')
    parser.add_argument('--keep', help='keep the OSM dumps in this directory')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args()

    inspector = os.path.join(args.map_creator, 'inspector.sh')
    if not os.path.isfile(inspector):
        sys.exit('inspector.sh not found in %s' % args.map_creator)
    out_dir = args.keep or tempfile.mkdtemp(prefix='europe_places.')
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
                    count_tag([t for t in node_tags.values() if t.get('point') == 'depth'], 'point')))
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
