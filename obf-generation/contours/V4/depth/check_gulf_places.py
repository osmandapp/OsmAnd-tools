#!/usr/bin/env python3
"""Check the places of the Gulf depth map complaints in the built OBF.

    check_gulf_places.py OBF [--map-creator DIR] [--keep DIR] [--verbose]

- -89.42/29.55 and -89.38/29.55 (Mississippi Sound, west and east of the -89.4 chart neat line):
  both are 2-5 m (areatype=2) and the west side is not the 5-10 m class of the 6-30 ft band;
- -89.45/29.60: the 0-2 m area west of that band is areatype=0;
- -84.05/30.03 (west of the -84 chart neat line) is 2-5 m, -83.98/30.03 (east of it) is 0-2 m:
  the soundings jump from 2.4-4.8 m to 0.1-0.8 m there, so the class change is real;
- -84.05/29.97 and -83.98/29.97 (south of 30 N) are 2-5 m; the 0-5 m band there has equal
  soundings of both classes, and a tie keeps the class of the band (2-5 m);
- -83.68/29.71 and -83.68/29.69 (Suwannee Sound, west of the 0-5 m band) are 5-10 m;
- -83.66/29.71, -83.62/29.71 and -83.62/29.69 (the 0-5 m band on both sides of the 29.7 chart
  neat line): no class has three quarters of the soundings, a weak majority keeps the class of the
  band (2-5 m), so the fill does not step at the line;
- -82.74/27.40 and -82.715/27.40 (Sarasota, the 9.1-10.9 m band): no depth area, most soundings
  are deeper than 10 m; -82.69/27.40 is 5-10 m in the neighbouring 5.4-9.1 m band;
- Nassau Sound -81.55,30.55,-81.30,30.40: no depth areas, contours or soundings at all (the
  Atlantic side of Florida is cut from the Gulf map).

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
    ('bandclass', -89.46, 29.58, -89.34, 29.52, 13),
    ('bigbend', -84.08, 30.08, -83.82, 29.92, 14),
    ('suwannee', -83.70, 29.73, -83.59, 29.67, 15),
    ('sarasota', -82.80, 27.48, -82.65, 27.34, 14),
    ('nassau', -81.55, 30.55, -81.30, 30.40, 15),
)

# place: (lon, lat, expected areatype, areatype that must not cover the point), see the docstring
POINTS = {
    'bandclass': (
        (-89.42, 29.55, '2', '5'),
        (-89.38, 29.55, '2', '5'),
        (-89.45, 29.60, '0', '5'),
    ),
    'bigbend': (
        (-84.05, 30.03, '2', '5'),
        (-83.98, 30.03, '0', '2'),
        (-84.05, 29.97, '2', '5'),
        (-83.98, 29.97, '2', '0'),
    ),
    'suwannee': (
        (-83.68, 29.71, '5', '0'),
        (-83.66, 29.71, '2', '0'),
        (-83.62, 29.71, '2', '0'),
        (-83.68, 29.69, '5', '0'),
        (-83.62, 29.69, '2', '0'),
    ),
    'sarasota': (
        (-82.74, 27.40, 'none', ''),
        (-82.715, 27.40, 'none', ''),
        (-82.69, 27.40, '5', 'none'),
    ),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('obf', help='Gulf_of_Mexico_north-west_contours.depth.obf')
    parser.add_argument('--map-creator', default=os.path.expanduser('~/utilites/OsmAndMapCreator-main'),
                        help='unzipped OsmAndMapCreator with inspector.sh')
    parser.add_argument('--keep', help='keep the OSM dumps in this directory')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args()

    inspector = os.path.join(args.map_creator, 'inspector.sh')
    if not os.path.isfile(inspector):
        sys.exit('inspector.sh not found in %s' % args.map_creator)
    out_dir = args.keep or tempfile.mkdtemp(prefix='gulf_places.')
    os.makedirs(out_dir, exist_ok=True)
    failed = 0

    def ok(msg):
        print('OK   %s' % msg)

    def fail(msg):
        nonlocal failed
        failed += 1
        print('FAIL %s' % msg)

    try:
        dumps = {}
        for name, w, n, e, s, zoom in PLACES:
            osm = dump(args.obf, inspector, name, w, n, e, s, zoom, out_dir)
            nodes, node_tags, ways, rels = read_osm(osm)
            objects = area_objects(nodes, ways, rels)
            dumps[name] = (nodes, node_tags, ways, rels, objects)
            if args.verbose:
                print('     %s: %d areas, %d contours, %d soundings' % (
                    name, len(objects), count_tag([t for _, t in ways.values()], 'contourtype'),
                    count_tag(list(node_tags.values()), 'depth')))

        for place, points in POINTS.items():
            for lon, lat, cls, forbidden in points:
                hit = covers(dumps[place][4], lon, lat)
                if cls == 'none':
                    if not hit:
                        ok('%s: %.6f/%.6f has no depth area' % (place, lon, lat))
                    else:
                        fail('%s: %.6f/%.6f has %s, expected no depth area' % (
                            place, lon, lat, ','.join(sorted(hit))))
                elif cls in hit and forbidden not in hit:
                    ok('%s: %.6f/%.6f is areatype=%s' % (place, lon, lat, cls))
                else:
                    fail('%s: %.6f/%.6f has %s, expected areatype=%s without %s' % (
                        place, lon, lat, ','.join(sorted(hit)) or 'no band', cls, forbidden))

        _, node_tags, ways, _, objects = dumps['nassau']
        n_areas = len(objects)
        n_contours = count_tag([t for _, t in ways.values()], 'contourtype')
        n_points = count_tag(list(node_tags.values()), 'depth')
        if n_areas or n_contours or n_points:
            fail('nassau: %d areas, %d contours, %d soundings at Nassau Sound' % (
                n_areas, n_contours, n_points))
        else:
            ok('nassau: Nassau Sound is empty')
    finally:
        if not args.keep:
            shutil.rmtree(out_dir, ignore_errors=True)

    if failed:
        sys.exit('%d check(s) failed' % failed)
    print('all checks passed')


if __name__ == '__main__':
    main()
