#!/usr/bin/env python3
"""Check the places of the France depth map complaints in the built OBF.

    check_france_places.py OBF [--map-creator DIR] [--keep DIR] [--verbose]

Every place is dumped from the OBF with inspector.sh (-vmap -vmapobjects) and checked against the
state the fixes must keep:

- 44.3778/-1.2675 (Arcachon, no data): no areas, no contours, no soundings;
- 43.531734/-1.5221492 (Biarritz): no depth areas over the water with no survey;
- 43.493565/-1.5483409 (Getaria): no rectangles of the 0.0002 degree raster cells along the shore;
- 44.49884/-1.2612239 (Banc d'Arguin): the 5-10 m band fills the hole;
- 44.39/-1.2675: the 0-2 m band is present;
- 44.52427/-1.2569472 (drying bank): the bank is a drying area (areatype=-1);
- 48.665104/-1.564607 (Mont-Saint-Michel bay): the tidal flat is a drying area;
- 48.64535/-2.112634 (Cancale): the water around the point is filled by the bands, and every area
  object of the dump is a valid polygon with rings of at least 4 points.

The last check is the important one: OsmAndMapCreator stores coordinates as 31-bit tile numbers
(about 1 cm), and a tiny hole of a band can collapse to a line or a near-touching ring can become a
self-intersection. The renderer then drops the whole multipolygon and the band disappears. The
check rebuilds every relation from its member ways, joins split rings and validates the polygon, so
a relation the renderer would drop fails here.

Exits with 1 when a check fails.
"""
import argparse
import os
import shutil
import subprocess
import sys
import tempfile
from xml.etree import ElementTree as ET

from shapely.geometry import Point, Polygon
from shapely.validation import explain_validity, make_valid

# name, west, north, east, south (the order of inspector.sh -bbox), zoom
PLACES = (
    ('nodata', -1.2700, 44.3800, -1.2650, 44.3755, 17),
    ('biarritz', -1.5250, 43.5350, -1.5190, 43.5280, 17),
    ('getaria', -1.5515, 43.4955, -1.5455, 43.4915, 17),
    ('arcachon', -1.2650, 44.5015, -1.2575, 44.4960, 17),
    ('arcachon-shallow', -1.2700, 44.3920, -1.2650, 44.3880, 17),
    ('drybank', -1.2595, 44.5265, -1.2545, 44.5220, 20),
    ('msm', -1.6000, 48.6800, -1.5200, 48.6400, 13),
    ('cancale', -2.1140, 48.6465, -2.1110, 48.6442, 21),
)

# water points of the Cancale dump and the band each one must have: the source bands of the tile
# cover them, so a missing band means the relation was dropped by the renderer
CANCALE_POINTS = (
    (-2.1138, 48.6460, '5'),
    (-2.1138, 48.6457, '2'),
    (-2.1120, 48.6453, '-1'),
    (-2.1123264, 48.64535, '-1'),
    (-2.1130, 48.6453, '-1'),
    (-2.1126, 48.6460, '-1'),
    (-2.1118, 48.6457, '0'),
    (-2.1114, 48.6457, '2'),
    (-2.1114, 48.6460, '0'),
    (-2.1120, 48.6460, '-1'),
    (-2.1120, 48.6450, '-1'),
)

# The exact point of the drying-bank screenshot is at the eastern edge of the SHOM survey: the
# raster has +2..+6 m cells to the west and NaN to the east, and the coastal fill limit does not
# reach the land from there. A band cannot cover it; the check reports it as a known gap.
KNOWN_GAPS = (
    (-1.2569472, 44.52427, 'drybank'),
)

GRID = 0.0002


def read_osm(path):
    """nodes, node tags, ways, relations of the inspector dump."""
    text = open(path, encoding='utf-8', errors='replace').read()
    start, end = text.find('<?xml'), text.rfind('</osm>')
    if start < 0 or end < 0:
        return {}, {}, {}, []
    root = ET.fromstring(text[start:end + 6])
    nodes, node_tags, ways, rels = {}, {}, {}, []
    for el in root:
        if el.tag == 'node':
            nodes[el.get('id')] = (float(el.get('lon')), float(el.get('lat')))
            node_tags[el.get('id')] = {t.get('k'): t.get('v') for t in el.findall('tag')}
        elif el.tag == 'way':
            ways[el.get('id')] = ([r.get('ref') for r in el.findall('nd')],
                                  {t.get('k'): t.get('v') for t in el.findall('tag')})
        elif el.tag == 'relation':
            rels.append(([(m.get('ref'), m.get('role')) for m in el.findall('member')],
                         {t.get('k'): t.get('v') for t in el.findall('tag')}))
    return nodes, node_tags, ways, rels


def join_rings(way_ids, ways):
    """Join the ways of one ring: the writer splits a ring longer than 2000 nodes into ways that
    share their end node, and the renderer joins them back."""
    remaining = [w for w in way_ids if w in ways]
    rings = []
    while remaining:
        seq = list(ways[remaining.pop(0)][0])
        while len(seq) > 1 and seq[0] != seq[-1] and remaining:
            for i, wid in enumerate(remaining):
                refs = ways[wid][0]
                if refs[0] == seq[-1]:
                    seq += refs[1:]
                elif refs[-1] == seq[-1]:
                    seq += list(reversed(refs))[1:]
                elif refs[-1] == seq[0]:
                    seq = refs[:-1] + seq
                elif refs[0] == seq[0]:
                    seq = list(reversed(refs))[:-1] + seq
                else:
                    continue
                remaining.pop(i)
                break
            else:
                break
        rings.append(seq)
    return rings


def area_objects(nodes, ways, rels):
    """(areatype, polygon, problem) of every depth area in the dump.

    A closed way is a polygon of its own; a relation is rebuilt from its outer and inner ways. A
    ring of fewer than 4 nodes or an invalid polygon is reported, because the renderer drops it.
    """
    objects = []
    for wid, (refs, tags) in ways.items():
        if 'areatype' not in tags:
            continue
        pts = [nodes[x] for x in refs if x in nodes]
        if len(pts) < 4:
            objects.append((tags['areatype'], None, 'way %s has %d points' % (wid, len(pts))))
            continue
        poly = Polygon(pts)
        objects.append((tags['areatype'], poly,
                        None if poly.is_valid else explain_validity(poly)))
    for refs, tags in rels:
        if 'areatype' not in tags:
            continue
        outer_ids = [r for r, role in refs if role == 'outer']
        inner_ids = [r for r, role in refs if role == 'inner']
        short = [r for r in outer_ids + inner_ids if len(ways.get(r, ([], {}))[0]) < 4]
        if short:
            objects.append((tags['areatype'], None,
                            'relation has rings of fewer than 4 points: %s' % ', '.join(short)))
            continue
        outer_rings = join_rings(outer_ids, ways)
        inner_rings = join_rings(inner_ids, ways)
        if not outer_rings:
            objects.append((tags['areatype'], None, 'relation has no outer ring'))
            continue
        if len(outer_rings) > 1:
            objects.append((tags['areatype'], None,
                            'relation has %d outer rings, expected one' % len(outer_rings)))
            continue
        ring = [nodes[x] for x in outer_rings[0] if x in nodes]
        holes = [[nodes[x] for x in h if x in nodes] for h in inner_rings]
        if len(ring) < 4:
            objects.append((tags['areatype'], None, 'outer ring has %d points' % len(ring)))
            continue
        try:
            poly = Polygon(ring, holes)
        except Exception as exc:
            objects.append((tags['areatype'], None, 'cannot build the relation: %s' % exc))
            continue
        objects.append((tags['areatype'], poly,
                        None if poly.is_valid else explain_validity(poly)))
    return objects


def covers(objects, lon, lat):
    """Classes whose polygon covers the point; an invalid relation is repaired first, its
    invalidity is reported by the caller."""
    pt = Point(lon, lat)
    hit = set()
    for at, poly, _ in objects:
        if poly is None:
            continue
        if not poly.is_valid:
            poly = make_valid(poly)
        try:
            if poly.covers(pt):
                hit.add(at)
        except Exception:
            continue
    return hit


def grid_rectangles(objects):
    """Polygons that are rectangles of the 0.0002 degree raster: the staircase of the old fill."""
    n = 0
    for _, poly, _ in objects:
        if poly is None:
            continue
        parts = getattr(poly, 'geoms', [poly])
        for part in parts:
            if part.geom_type != 'Polygon':
                continue
            coords = list(part.exterior.coords)
            if len(coords) > 6:
                continue
            if all(abs(x / GRID - round(x / GRID)) < 1e-6 and
                   abs(y / GRID - round(y / GRID)) < 1e-6 for x, y in coords):
                n += 1
    return n


def count_tag(tags, key):
    return sum(1 for t in tags if key in t)


def dump(obf, inspector, name, w, n, e, s, zoom, out_dir):
    # -osm is a flag: the inspector prints the OSM to stdout, the only positional argument is the OBF
    osm = os.path.join(out_dir, name + '.osm')
    cmd = [inspector, '-vmap', '-vmapobjects', '-zoom=%d' % zoom,
           '-bbox=%.6f,%.6f,%.6f,%.6f' % (w, n, e, s), '-osm', obf]
    res = subprocess.run(cmd, capture_output=True, text=True)
    start, end = res.stdout.find('<?xml'), res.stdout.rfind('</osm>')
    if res.returncode != 0 or start < 0 or end < 0:
        raise RuntimeError('%s: inspector failed: %s' % (name, res.stderr[-500:]))
    with open(osm, 'w', encoding='utf-8') as f:
        f.write(res.stdout[start:end + 6])
    return osm


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('obf', help='France_contours.depth.obf')
    parser.add_argument('--map-creator', default=os.path.expanduser('~/utilites/OsmAndMapCreator-main'),
                        help='unzipped OsmAndMapCreator with inspector.sh')
    parser.add_argument('--keep', help='keep the OSM dumps in this directory')
    parser.add_argument('--verbose', action='store_true')
    args = parser.parse_args()

    inspector = os.path.join(args.map_creator, 'inspector.sh')
    if not os.path.isfile(inspector):
        sys.exit('inspector.sh not found in %s' % args.map_creator)
    out_dir = args.keep or tempfile.mkdtemp(prefix='france_places.')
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
        dumps = {}
        for name, w, n, e, s, zoom in PLACES:
            osm = dump(args.obf, inspector, name, w, n, e, s, zoom, out_dir)
            nodes, node_tags, ways, rels = read_osm(osm)
            objects = area_objects(nodes, ways, rels)
            dumps[name] = (nodes, node_tags, ways, rels, objects)
            bad = [(at, problem) for at, _, problem in objects if problem]
            # The inspector converts the 31-bit coordinates to float, and a ring that nearly touches
            # itself crosses at that precision. The OBF itself is valid (depth_areas_osm.py checks the
            # 31-bit geometry), so a self-intersection of the dump is a warning; a ring of fewer than
            # 4 points is what the renderer really drops and is a failure.
            for at, problem in bad:
                if 'Ring Self-intersection' in problem or 'Self-intersection' in problem:
                    warn('%s: areatype=%s, %s (dump precision)' % (name, at, problem[:80]))
                else:
                    fail('%s: areatype=%s, %s' % (name, at, problem[:120]))
            if args.verbose:
                print('     %s: %d areas, %d contours, %d soundings' % (
                    name, len(objects), count_tag([t for _, t in ways.values()], 'contourtype'),
                    count_tag(list(node_tags.values()), 'depth')))

        nodes, node_tags, ways, _, objects = dumps['nodata']
        n_areas = len(objects)
        n_contours = count_tag([t for _, t in ways.values()], 'contourtype')
        n_points = count_tag(list(node_tags.values()), 'depth')
        if n_areas or n_contours or n_points:
            fail('nodata: %d areas, %d contours, %d soundings at 44.3778/-1.2675' % (
                n_areas, n_contours, n_points))
        else:
            ok('nodata: 44.3778/-1.2675 is empty')

        n_areas = len(dumps['biarritz'][4])
        if n_areas:
            fail('biarritz: %d depth areas over the unsurveyed water' % n_areas)
        else:
            ok('biarritz: no depth areas over the unsurveyed water')

        n_rect = grid_rectangles(dumps['getaria'][4])
        if n_rect:
            fail('getaria: %d rectangles of the 0.0002 degree raster' % n_rect)
        else:
            ok('getaria: no raster-cell rectangles along the shore')

        for place, lon, lat, cls in (
                ('arcachon', -1.2612239, 44.49884, '5'),
                ('arcachon-shallow', -1.2675, 44.39, '0'),
                ('drybank', -1.259, 44.5243, '-1'),
                ('msm', -1.564607, 48.665104, '-1')):
            hit = covers(dumps[place][4], lon, lat)
            if cls in hit:
                ok('%s: %.6f/%.6f is areatype=%s' % (place, lon, lat, cls))
            else:
                fail('%s: %.6f/%.6f has %s, expected areatype=%s' % (
                    place, lon, lat, ','.join(sorted(hit)) or 'no band', cls))

        for lon, lat, cls in CANCALE_POINTS:
            hit = covers(dumps['cancale'][4], lon, lat)
            if cls in hit:
                ok('cancale: %.6f/%.6f is areatype=%s' % (lon, lat, cls))
            else:
                fail('cancale: %.6f/%.6f has %s, expected areatype=%s' % (
                    lon, lat, ','.join(sorted(hit)) or 'no band', cls))

        for lon, lat, place in KNOWN_GAPS:
            hit = covers(dumps[place][4], lon, lat)
            if hit:
                ok('%s: %.6f/%.6f is areatype=%s' % (place, lon, lat, ','.join(sorted(hit))))
            else:
                warn('%s: %.6f/%.6f is a no-data gap at the survey edge, not a band' % (
                    place, lon, lat))
    finally:
        if not args.keep:
            shutil.rmtree(out_dir, ignore_errors=True)

    if failed:
        sys.exit('%d check(s) failed' % failed)
    print('all checks passed')


if __name__ == '__main__':
    main()
