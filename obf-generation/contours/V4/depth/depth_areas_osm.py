#!/usr/bin/env python3
"""Depth areas (fill) as OSM multipolygons from charted depth area polygons, cut out of OSM land.

    depth_areas_osm.py SOURCE OUTPUT.osm.gz --layer LAYER --field MIN_DEPTH_FIELD [--field-max MAX_DEPTH_FIELD]
                       --land LAND [--soundings POINTS] [--exclude COVERAGE ...] [--nested] [--bbox W S E N]
                       [--cell 0.25] [--simplify 0] [--first-id N]

Every polygon is classed by its shallowest depth like the style colours it: areatype=-1 dries (below 0 m), 0 for
0-2 m, 2 for 2-5 m, 5 for 5-10 m; deeper ones are left out, the sea colour shows there.

With --field-max the band of the area (its shallowest and deepest depth) picks the class it covers most, so that a
chart drawn in feet does not paint a whole zone with the colour of its shallow edge: the US 30-60 ft zone
(9.1-18.2 m) is deeper than 10 m for most of its range and is left out instead of being coloured 5-10 m.
A band that no class covers for at least three quarters of its range is too broad to be classed that way: with
--soundings the class is then the one of most charted soundings inside the area, so a 6-30 ft band with 2-3 m
soundings is not painted 5-10 m next to a 6-12 ft band of the neighbouring chart. A tie or a weak majority (below
three quarters) keeps the class of the band, so the result does not depend on the order of the soundings and two
pieces of one 0-5 m band on the two sides of a chart neat line do not get different classes. Polygons of one class are
merged per CELL degree square (fewer vertices than the charted bands, which the classes join), OSM land is cut out
(a dry band must not lie on the beach) after the simplification, so the coast keeps the
exact land boundary, and the result is written as closed ways or multipolygon relations tagged
contourarea=depth, areatype=...

--nested: every polygon is "shallower than" its class limit, as polygons of a grid above a level are, so a class
contains the shallower ones. Classes are cut one by one from the shallowest, each minus all shallower classes.
"""
import argparse, sys
import gzip
import math
import os
import shutil
import tempfile

from osgeo import gdal, ogr
from shapely import contains_xy, from_wkb
from shapely.geometry import Point as SPoint, Polygon as SPolygon
from shapely.strtree import STRtree

from depth_osm_exclude import Coverage

ogr.UseExceptions()
# IsValid() reports every self-intersection of the gdal_contour bands as a warning; MakeValid() fixes them
gdal.PushErrorHandler('CPLQuietErrorHandler')


CLASSES = (('-1', -1e9, 0.0), ('0', 0.0, 2.0), ('2', 2.0, 5.0), ('5', 5.0, 10.0), (None, 10.0, 1e9))

# A band whose largest class covers less than this share is too broad to be classed by the band alone:
# 6-30 ft (1.8-9.1 m) is 56% in 5-10 m, but the soundings inside it may all be 2-3 m.
BAND_SHARE = 0.75
# The soundings override the band only when this share of them is in one class: a weak majority would switch
# one piece of a 0-5 m band to 0-2 m and the piece across the chart neat line to 2-5 m, stepping at the line.
# Three quarters keeps Suwannee (73%) on the band class; the Sarasota 9.1-10.9 m band is left out by the
# band tie in areatype, not by this share.
SOUNDINGS_SHARE = 0.75
MIN_SOUNDINGS = 3

# Mapped land smaller than this (square degrees, about 12 000 m2) is a sandbank or a rock of the
# tidal flat: the band fills it, the land/sand style draws on top.
MIN_LAND = 1e-6


def areatype(depth, deepest=None):
    """The class of an area: by its shallowest depth, or, with the deepest one, the class its band covers most;
    a band half deeper than 10 m is left out (no class)."""
    if deepest is None or deepest <= depth:
        for at, lo, hi in CLASSES:
            if depth < hi:
                return at
        return None
    best, best_over = None, 0.0
    for at, lo, hi in CLASSES:
        over = min(deepest, hi) - max(depth, lo)
        # A band half deeper than 10 m (9.1-10.9, 5-15) is left out: painting it 5-10 m hides the
        # deeper half and steps against the unfilled part of the same band.
        if over > best_over or (over == best_over and at is None):
            best, best_over = at, over
    return best


def band_share(depth, deepest):
    """The share of the band covered by its largest class."""
    if deepest <= depth:
        return 1.0
    best = 0.0
    for _, lo, hi in CLASSES:
        best = max(best, min(deepest, hi) - max(depth, lo))
    return best / (deepest - depth)


def box(w, s, e, n):
    return ogr.CreateGeometryFromWkt('POLYGON((%r %r,%r %r,%r %r,%r %r,%r %r))' % (w, s, e, s, e, n, w, n, w, s))


def segment_km(a, b):
    """Approximate length of a lon/lat segment: a flat earth with the longitude scaled by the mean latitude."""
    dx = (b[0] - a[0]) * 111.32 * math.cos(math.radians((a[1] + b[1]) / 2))
    dy = (b[1] - a[1]) * 111.32
    return math.hypot(dx, dy)


def polygons(g):
    """The polygon parts as clones: a part got by GetGeometryRef dies with its parent, and the parent is often a
    temporary (MakeValid, Intersection) - using the part after that crashes GDAL."""
    if g is None or g.IsEmpty():
        return []
    t = ogr.GT_Flatten(g.GetGeometryType())
    if t == ogr.wkbPolygon:
        return [g.Clone()]
    if t in (ogr.wkbMultiPolygon, ogr.wkbGeometryCollection):
        out = []
        for i in range(g.GetGeometryCount()):
            out += polygons(g.GetGeometryRef(i))
        return out
    return []


def multipolygon(parts):
    mp = ogr.Geometry(ogr.wkbMultiPolygon)
    for p in parts:
        mp.AddGeometry(p)
    return mp


OBF_GRID = 1 << 31


def obf_point(x, y):
    """The point as the OBF map index stores it: 31-bit tile numbers, about 1 cm."""
    mx = (x + 180.0) / 360.0
    my = (1.0 - math.log(math.tan(math.radians(y)) + 1.0 / math.cos(math.radians(y))) / math.pi) / 2.0
    qx = int(round(mx * OBF_GRID))
    qy = int(round(my * OBF_GRID))
    return (qx * 360.0 / OBF_GRID - 180.0,
            math.degrees(math.atan(math.sinh(math.pi - 2.0 * math.pi * qy / OBF_GRID))))


def obf_ring(ring):
    """The ring at the OBF precision: consecutive duplicates and the closing point are removed."""
    pts = []
    for i in range(ring.GetPointCount()):
        p = obf_point(ring.GetX(i), ring.GetY(i))
        if not pts or p != pts[-1]:
            pts.append(p)
    if len(pts) > 1 and pts[0] == pts[-1]:
        pts.pop()
    return pts


def thin_ring(pts):
    """A ring thinner than the map data precision.

    The renderer collapses a sliver of a few centimetres to a line; when that sliver is a hole of a
    multipolygon, the whole relation becomes invalid and the band disappears. Such a hole is not
    written at all, and a band polygon that is itself a sliver is dropped: neither is visible even
    at the deepest zoom.
    """
    p = SPolygon(pts)
    if not p.is_valid:
        p = p.buffer(0)
        if p.is_empty:
            return True
    rect = p.minimum_rotated_rectangle
    if rect.is_empty or rect.geom_type != 'Polygon':
        return True
    c = list(rect.exterior.coords)
    width = min(math.hypot(c[1][0] - c[0][0], c[1][1] - c[0][1]),
                math.hypot(c[3][0] - c[0][0], c[3][1] - c[0][1]))
    return width < 1.2e-5


def obf_polygon(p):
    """The polygon as the OBF map index stores it.

    The index keeps coordinates as 31-bit tile numbers (about 1 cm): a small hole collapses to a
    line, and a ring that nearly touches itself can cross. The renderer drops such a multipolygon,
    and the whole band disappears. The rings are quantized here, degenerate ones dropped, and the
    result is repaired at that precision, so the written object is the one the renderer keeps.
    """
    outer = obf_ring(p.GetGeometryRef(0))
    if len(outer) < 3 or thin_ring(outer):
        return None
    ring = ogr.Geometry(ogr.wkbLinearRing)
    for x, y in outer:
        ring.AddPoint_2D(x, y)
    ring.AddPoint_2D(*outer[0])
    poly = ogr.Geometry(ogr.wkbPolygon)
    poly.AddGeometry(ring)
    for k in range(1, p.GetGeometryCount()):
        inner = obf_ring(p.GetGeometryRef(k))
        if len(inner) < 3 or thin_ring(inner):
            continue
        hole = ogr.Geometry(ogr.wkbLinearRing)
        for x, y in inner:
            hole.AddPoint_2D(x, y)
        hole.AddPoint_2D(*inner[0])
        poly.AddGeometry(hole)
    return poly


def obf_parts(p):
    """The polygon split into the parts that are valid at the OBF precision."""
    parts = [obf_polygon(p)]
    for _ in range(4):
        parts = [x for x in parts if x is not None]
        bad = [x for x in parts if not x.IsValid()]
        if not bad:
            break
        parts = [x for x in parts if x.IsValid()]
        for x in bad:
            try:
                fixed = x.MakeValid()
            except Exception:
                fixed = x.Buffer(0)
            parts += [y for y in (obf_polygon(q) for q in polygons(fixed)) if y is not None]
    # a sliver left at a repaired crossing is smaller than a pixel of the deepest zoom
    return [x for x in parts if x is not None and x.IsValid() and x.GetArea() > 1e-12]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('source')
    parser.add_argument('output')
    parser.add_argument('--layer', required=True)
    parser.add_argument('--field', required=True, help='shallowest depth of the area, metres, negative dries')
    parser.add_argument('--field-max', help='deepest depth of the area, metres: the class is the one its band covers most')
    parser.add_argument('--soundings', help='point layer: the class of a band that no class covers for three quarters is '
                                            'the one of a clear majority (three quarters) of the soundings inside the area')
    parser.add_argument('--soundings-layer', default='soundings')
    parser.add_argument('--soundings-field', default='depth')
    parser.add_argument('--land', required=True)
    parser.add_argument('--water', help='water polygons of the map: the bands are cut by them, so the fill ends on '
                                        'the shoreline the map draws instead of the raster cell edge')
    parser.add_argument('--exclude', action='append', help='polygons of another depth map, repeatable')
    parser.add_argument('--bbox', nargs=4, type=float, metavar=('W', 'S', 'E', 'N'))
    parser.add_argument('--cell', type=float, default=0.25)
    parser.add_argument('--simplify', type=float, default=0, help='tolerance in degrees; default 0 keeps every vertex')
    parser.add_argument('--max-segment', type=float, default=0,
                        help='split a longer straight segment of a ring with points on it, kilometres; 0 keeps it')
    parser.add_argument('--first-id', type=int, default=700000000)
    parser.add_argument('--nested', action='store_true', help='a class holds the shallower ones: cut them out')
    parser.add_argument('--cumulative', action='store_true',
                        help='the bands are disjoint: make each class cover all shallower classes, so the class has no '
                             'hole at the inner contour and no inner ring is written to the map')
    args = parser.parse_args()

    src = ogr.Open(args.source)
    layer = src.GetLayer(args.layer)
    land_src = ogr.Open(args.land)
    land = land_src.GetLayer(0)
    water_src = ogr.Open(args.water) if args.water else None
    water = water_src.GetLayer(0) if water_src is not None else None
    excluded = Coverage(args.exclude, args.cell) if args.exclude else None
    soundings, sound_depths, sound_tree = [], [], None
    if args.soundings:
        sound_src = ogr.Open(args.soundings)
        sound_lyr = sound_src.GetLayer(args.soundings_layer)
        for f in sound_lyr:
            depth, g = f.GetField(args.soundings_field), f.GetGeometryRef()
            if depth is None or g is None:
                continue
            depth = float(depth)
            if ogr.GT_Flatten(g.GetGeometryType()) == ogr.wkbMultiPoint:
                points = [g.GetGeometryRef(k) for k in range(g.GetGeometryCount())]
            else:
                points = [g]
            for p in points:
                soundings.append(SPoint(p.GetX(), p.GetY()))
                sound_depths.append(depth)
        if soundings:
            sound_tree = STRtree(soundings)
        print('depth areas: %d soundings' % len(soundings))
    w, s, e, n = args.bbox if args.bbox else layer.GetExtent()[0:1] + layer.GetExtent()[2:3] + \
        layer.GetExtent()[1:2] + layer.GetExtent()[3:4]
    c = args.cell
    # The OBF writer resolves a relation only when its id is greater than the ids of all ways of the
    # file and the file is grouped: nodes, ways, relations. Nodes and ways share the counter; the
    # relations get first_id // 1000, above every way id, and the build passes a first id unique per
    # tile, so the relations of different tiles of one map section do not collide either.
    nid = args.first_id
    rid = args.first_id // 1000
    written = 0
    class_cache = {}

    def soundings_class(geom, fallback):
        """(class, count) of the soundings inside the polygon: the class of a clear majority of them, None when
        deeper than 10 m. A tie or a weak majority keeps the class of the band, so the result does not depend on
        the order of the soundings and pieces of one band across a chart neat line do not step."""
        if sound_tree is None:
            return None, 0
        sgeom = from_wkb(bytes(geom.ExportToWkb()))
        idx = sound_tree.query(sgeom)
        if len(idx) < MIN_SOUNDINGS:
            return None, 0
        inside = contains_xy(sgeom, [soundings[i].x for i in idx], [soundings[i].y for i in idx])
        counts = {}
        for i, ok in zip(idx, inside):
            if ok:
                at = areatype(sound_depths[i])
                counts[at] = counts.get(at, 0) + 1
        total = sum(counts.values())
        if total < MIN_SOUNDINGS:
            return None, 0
        best = max(counts.values())
        winners = [at for at, n in counts.items() if n == best]
        if len(winners) > 1 or best < SOUNDINGS_SHARE * total:
            return fallback, total
        return winners[0], total
    # MapCreator loses some multipolygons when nodes, ways and relations are interleaved: a relation
    # that follows the ways of another feature is not resolved and the band disappears from the map.
    # The three kinds are written to temporary files and the OSM is assembled nodes, ways, relations.
    with tempfile.TemporaryDirectory(prefix='depth_areas.') as tmp:
        f_nodes = open(os.path.join(tmp, 'nodes.osm'), 'w', encoding='utf-8')
        f_ways = open(os.path.join(tmp, 'ways.osm'), 'w', encoding='utf-8')
        f_rels = open(os.path.join(tmp, 'relations.osm'), 'w', encoding='utf-8')

        def ring(r, tags='', split=True):
            """Write one closed way, or connected open ways for a multipolygon when the OSM node limit requires it."""
            nonlocal nid
            pts = [(r.GetX(i), r.GetY(i)) for i in range(r.GetPointCount())]
            if len(pts) > 1 and pts[0] == pts[-1]:
                pts.pop()
            refs = []
            for i, a in enumerate(pts):
                b = pts[(i + 1) % len(pts)]
                points = [a]
                if args.max_segment > 0:
                    # a long straight edge is split with points on it: the shape is the same, but the renderer
                    # gets short segments instead of one that spans a lot of tiles
                    parts = int(math.ceil(segment_km(a, b) / args.max_segment))
                    for k in range(1, parts):
                        t = float(k) / parts
                        points.append((a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t))
                for x, y in points:
                    nid += 1
                    # 9 decimals: the point is already quantized to the 31-bit OBF grid, and 7 would
                    # round it by up to half a grid step (about 5 mm) and could cross a repaired ring
                    f_nodes.write('<node id="-%d" visible="true" lat="%.9f" lon="%.9f"/>\n' % (nid, y, x))
                    refs.append(nid)
            # The closing node is repeated in a single way. Split rings share the end vertex of adjacent ways;
            # only the relation is tagged then, as for any other multipolygon with several outer ways.
            # Inner rings are not split: the OBF writer joins the ways of an outer ring, but takes every inner
            # way as a separate hole, so a split hole becomes two open rings and the whole multipolygon is lost.
            sequence = refs + refs[:1]
            ways = []
            start = 0
            while start < len(sequence) - 1:
                end = min(start + 1999, len(sequence) - 1) if split else len(sequence) - 1
                part = sequence[start:end + 1]
                nid += 1
                way_tags = tags if len(sequence) <= 2000 or not split else ''
                f_ways.write('<way id="-%d" visible="true">%s%s</way>\n' % (
                    nid, ''.join('<nd ref="-%d"/>' % x for x in part), way_tags))
                ways.append(nid)
                start = end
            return ways

        def emit(area, at):
            """Write one final band polygon: each part as a way, a multipolygon when it has holes."""
            nonlocal rid, written
            for p in polygons(area):
                for q in obf_parts(p):
                    outer = q.GetGeometryRef(0)
                    if outer.GetPointCount() < 4:
                        continue
                    tags = '<tag k="contourarea" v="depth"/><tag k="areatype" v="%s"/>' % at
                    inners = [q.GetGeometryRef(k) for k in range(1, q.GetGeometryCount())
                              if q.GetGeometryRef(k).GetPointCount() >= 4]
                    ow = ring(outer, tags if not inners else '')
                    iw = []
                    for r in inners:
                        iw += ring(r, split=False)
                    if inners or len(ow) > 1:
                        rid += 1
                        members = ''.join('<member type="way" ref="-%d" role="outer"/>' % x for x in ow)
                        members += ''.join('<member type="way" ref="-%d" role="inner"/>' % x for x in iw)
                        f_rels.write('<relation id="-%d" visible="true">%s'
                                     '<tag k="type" v="multipolygon"/>%s</relation>\n' % (rid, members, tags))
                    written += 1

        for i in range(math.floor(w / c), math.ceil(e / c)):
            for j in range(math.floor(s / c), math.ceil(n / c)):
                cell = box(max(w, i * c), max(s, j * c), min(e, (i + 1) * c), min(n, (j + 1) * c))
                x0, x1, y0, y1 = cell.GetEnvelope()
                layer.SetSpatialFilterRect(x0, y0, x1, y1)
                classes = {}
                for f in layer:
                    depth, g = f.GetField(args.field), f.GetGeometryRef()
                    deepest = f.GetField(args.field_max) if args.field_max else None
                    if depth in (None, '') or g is None:
                        continue
                    # a layer made from an empty query may have its depth as text
                    depth = float(depth)
                    deepest = float(deepest) if deepest not in (None, '') else None
                    at = areatype(depth, deepest)
                    # A chart band wider than the depth classes (6-30 ft) is classed by its soundings, not
                    # by the share of the band: the band alone would paint all of it 5-10 m at the neat line
                    # of a chart whose neighbouring band (6-12 ft) carries 2-3 m soundings.
                    if deepest is not None and deepest > depth and band_share(depth, deepest) < BAND_SHARE:
                        key = f.GetFID()
                        if key > 0 and key in class_cache:
                            at = class_cache[key]
                        else:
                            at, found = soundings_class(g, at)
                            if found < MIN_SOUNDINGS:
                                at = areatype(depth, deepest)
                            elif key > 0:
                                class_cache[key] = at
                    if at is None:
                        continue
                    # a band of a lake is one multipolygon of tens of thousands of parts: clipped to the cell
                    # first, the union and the overlays below work on the cell instead of the whole lake
                    try:
                        clipped = g.Intersection(cell)
                    except Exception:
                        clipped = (g.MakeValid() if not g.IsValid() else g).Intersection(cell)
                    classes.setdefault(at, []).extend(polygons(clipped))
                if not classes:
                    continue
                land.SetSpatialFilterRect(x0, y0, x1, y1)
                # clipped to the cell first: a complete land polygon is a continent, its union alone takes seconds.
                # A mapped sandbank or rock smaller than MIN_LAND is part of the tidal flat: the band fills it,
                # otherwise every such polygon leaves a rectangle of open sea around it in the drying area
                dry = multipolygon(p for f in land for p in polygons(f.GetGeometryRef().Intersection(cell))
                                   if p.GetArea() >= MIN_LAND)
                dry = dry.UnionCascaded() if dry.GetGeometryCount() else None
                wet = None
                if water is not None:
                    water.SetSpatialFilterRect(x0, y0, x1, y1)
                    mp = multipolygon(p for f in water for p in polygons(f.GetGeometryRef().Intersection(cell)))
                    wet = mp.UnionCascaded() if mp.GetGeometryCount() else None
                    if wet is None:
                        # The land sentinel lies in the 0-2 class, so a cell with no water would be
                        # written as a rectangle of land; there is nothing valid to write there.
                        continue
                exclude = excluded.near(x0, y0, x1, y1) if excluded is not None else None
                shallower = None
                for at, geoms in sorted(classes.items(), key=lambda c: int(c[0])):
                    # every part is made valid on its own: MakeValid() of the whole multipolygon treats the parts
                    # that touch or overlap (the bands of a chart do) as an error and cuts holes where they meet
                    try:
                        mp = multipolygon(p for g in geoms for p in polygons(g if g.IsValid() else g.MakeValid()))
                        area = mp.UnionCascaded()
                        if area is None or area.IsEmpty() or not area.IsValid():
                            area = mp.Buffer(0)  # the same union, the slow way, for a GEOS that gave up
                        area = area.Intersection(cell)
                        if args.nested:
                            own = area
                            if shallower is not None:
                                area = area.Difference(shallower)
                            shallower = own if shallower is None else shallower.Union(own)
                        elif args.cumulative:
                            if shallower is not None:
                                area = area.Union(shallower)
                            shallower = area
                        # simplify before the land cut: the coast then stays exactly on the land
                        # boundary, a simplify after the cut would move it and leave small gaps
                        area = area.SimplifyPreserveTopology(args.simplify)
                        # Cut another map after simplifying too: no sliver may move back across its boundary
                        if exclude is not None and area.Intersects(exclude):
                            area = area.Difference(exclude)
                        if dry is not None and area.Intersects(dry):
                            try:
                                area = area.Difference(dry)
                            except Exception:
                                # a GEOS that cannot assign the free holes of the result: the same cut
                                # on repaired geometries
                                area = area.Buffer(0).Difference(dry.Buffer(0))
                        if wet is not None:
                            # the fill ends on the water polygon the map draws, not on the edge of the raster
                            # cell that happens to hold the shore: no staircase, nothing on the land
                            area = area.Intersection(wet)
                            if area is None or area.IsEmpty():
                                continue
                    except Exception as e:
                        # one broken band must not stop the tile
                        print('skipped the area %s at %.4f,%.4f: %s' % (at, x0, y0, e), file=sys.stderr)
                        continue
                    # The difference of two bands can leave a self-intersection (it does at the tail of a
                    # narrow strip). The fill is written as is, and a tessellator drops the lobes of such a
                    # polygon or fills the wrong side: the band gets holes and its edge steps off the
                    # isobath. MakeValid splits the ring at the crossing, so every part is a clean polygon.
                    if not area.IsValid():
                        try:
                            area = area.MakeValid()
                        except Exception:
                            area = area.Buffer(0)
                        if area is None or area.IsEmpty():
                            continue
                    emit(area, at)
        for f in (f_nodes, f_ways, f_rels):
            f.close()
        with gzip.open(args.output, 'wt', compresslevel=5) as out:
            out.write("<?xml version='1.0' encoding='UTF-8'?>\n"
                      "<osm version='0.6' upload='false' generator='depth_areas_osm'>\n")
            for name in ('nodes.osm', 'ways.osm', 'relations.osm'):
                with open(os.path.join(tmp, name), encoding='utf-8') as f:
                    shutil.copyfileobj(f, out)
            out.write('</osm>\n')
    print('depth areas written: %d' % written)


if __name__ == '__main__':
    main()
