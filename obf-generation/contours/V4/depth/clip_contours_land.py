#!/usr/bin/env python3
"""Cut contour lines by the OSM land polygons, keeping only the part in the water.

    clip_contours_land.py CONTOURS.gpkg LAND.gpkg OUTPUT.gpkg [--layer contours]
                          [--land-layer LAYER ...] [--step METRES]

The water outline of a sea map is the complement of the land, and that complement is one huge
multipolygon: 2.9 million vertices for a 10 degree tile, so intersecting every contour with it
takes 20 minutes. A prepared union answers a point test in microseconds, so the clipping is a
point test, not an overlay.

A vertex inside the land is not enough. A contour segment is tens of metres long, and a pier or
a breakwater may be only a few metres wide: the segment enters and leaves the land between two
vertices that are both in the water, and the line is drawn across the pier. The segments that
meet the land are found with one prepared ``intersects`` over the whole layer, and only those
are sampled every few metres; the runs of samples inside the land are cut out and the boundary
is found by bisection. The lines in open water are kept untouched.

The output keeps every attribute and the layer name of the input.
"""
import argparse

import fiona
import geopandas as gpd
import numpy as np
import pandas as pd
import shapely

CHUNK = 1_000_000


def read_land(path, layers):
    parts = [gpd.read_file(path, layer=name) for name in layers]
    return gpd.GeoDataFrame(pd.concat(parts, ignore_index=True), geometry='geometry',
                            crs=parts[0].crs)


def bisect(a, b, a_inside, land):
    """The point where the segment a-b crosses the shore, a is on the a_inside side."""
    lo, hi = 0.0, 1.0
    for _ in range(12):
        mid = (lo + hi) / 2
        p = a + (b - a) * mid
        if bool(shapely.contains_xy(land, p[0], p[1])) == a_inside:
            lo = mid
        else:
            hi = mid
    return a + (b - a) * ((lo + hi) / 2)


def assemble(cs, inside, extras):
    """The outside parts of one vertex chain, with the crossing points added to the shore."""
    points = []
    flags = []
    for i in range(len(cs) - 1):
        points.append(cs[i])
        flags.append(bool(inside[i]))
        for _, p, flag in sorted(extras.get(i, []), key=lambda e: e[0]):
            points.append(p)
            flags.append(flag)
    points.append(cs[-1])
    flags.append(bool(inside[-1]))
    pieces = []
    run = []
    for p, flag in zip(points, flags):
        if flag:
            if len(run) >= 2:
                pieces.append(run)
            run = []
        else:
            run.append((float(p[0]), float(p[1])))
    if len(run) >= 2:
        pieces.append(run)
    return [shapely.LineString(p) for p in pieces]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('contours')
    ap.add_argument('land')
    ap.add_argument('output')
    ap.add_argument('--layer', default='contours')
    ap.add_argument('--land-layer', action='append',
                    help='land layer, repeatable; default: every layer of the file')
    ap.add_argument('--step', type=float, default=2.0,
                    help='sampling step in metres, default 2 (a pier narrower than this may be '
                         'crossed between two samples)')
    args = ap.parse_args()

    cont = gpd.read_file(args.contours, layer=args.layer)
    layers = args.land_layer or fiona.listlayers(args.land)
    land = read_land(args.land, layers)
    if cont.crs is not None and land.crs is not None and cont.crs != land.crs:
        land = land.to_crs(cont.crs)
    merged = shapely.coverage_union_all(land.geometry.values)
    shapely.prepare(merged)
    print('%s: %d lines, land %d vertices'
          % (args.contours, len(cont), shapely.get_num_coordinates(merged)), flush=True)

    contours = []
    for i, g in enumerate(cont.geometry.values):
        for part in shapely.get_parts(g):
            c = shapely.get_coordinates(part)
            if len(c) >= 2:
                contours.append((i, c))
    if not contours:
        cont.to_file(args.output, layer=args.layer, driver='GPKG')
        print('%s: no contours' % args.output)
        return
    sizes = np.array([len(c) for _, c in contours])
    offsets = np.concatenate([[0], np.cumsum(sizes)[:-1]])
    vertices = np.vstack([c for _, c in contours])
    seg_start = np.concatenate([np.arange(n - 1) + o for n, o in zip(sizes, offsets)])
    a = vertices[seg_start]
    b = vertices[seg_start + 1]
    seg_index = np.concatenate([np.arange(n - 1) for n in sizes])
    seg_part = np.repeat(np.arange(len(contours)), sizes - 1)
    print('  %d parts, %d segments' % (len(contours), len(a)), flush=True)

    # one prepared intersects for the whole layer: only the segments that meet the land
    hit = np.zeros(len(a), dtype=bool)
    for start in range(0, len(a), CHUNK):
        stop = min(start + CHUNK, len(a))
        lines = shapely.linestrings(np.stack([a[start:stop], b[start:stop]], axis=1))
        hit[start:stop] = shapely.intersects(merged, lines)
    print('  %d segments meet the land' % int(hit.sum()), flush=True)

    hit_ids = np.nonzero(hit)[0]
    in_a = np.zeros(len(a), dtype=bool)
    in_b = np.zeros(len(a), dtype=bool)
    in_a[hit_ids] = shapely.contains_xy(merged, a[hit_ids, 0], a[hit_ids, 1])
    in_b[hit_ids] = shapely.contains_xy(merged, b[hit_ids, 0], b[hit_ids, 1])

    # sample the hit segments every few metres and cut out the runs inside the land; a segment
    # with an endpoint inside is cut by one bisection between the endpoints
    step = args.step / 111320.0
    sampled = hit_ids[~in_a[hit_ids] & ~in_b[hit_ids]]
    if len(sampled):
        length = np.hypot(*(b[sampled] - a[sampled]).T)
        counts = np.maximum(1, np.minimum(400, np.ceil(length / step).astype(int)))
        t = np.concatenate([(np.arange(n) + 1) / (n + 1) for n in counts])[:, None]
        aa = np.repeat(a[sampled], counts, axis=0)
        bb = np.repeat(b[sampled], counts, axis=0)
        samples = aa + (bb - aa) * t
        owner = np.repeat(sampled, counts)
        sample_inside = shapely.contains_xy(merged, samples[:, 0], samples[:, 1])
    else:
        counts = np.array([], dtype=int)
        samples = np.empty((0, 2))
        owner = np.empty(0, dtype=int)
        sample_inside = np.empty(0, dtype=bool)
    print('  %d samples, %d in land' % (len(samples), int(sample_inside.sum())), flush=True)
    sample_start = {}
    pos = 0
    for j, n in zip(sampled, counts):
        sample_start[int(j)] = pos
        pos += int(n)

    extras = {}
    inside = np.zeros(len(vertices), dtype=bool)
    inside[seg_start[hit_ids]] = in_a[hit_ids]
    inside[seg_start[hit_ids] + 1] = in_b[hit_ids]
    for j in sampled:
        j = int(j)
        start = sample_start[j]
        n = int(counts[np.searchsorted(sampled, j)])
        key = (int(seg_part[j]), int(seg_index[j]))
        # the full chain of the segment: the two vertices, the samples, and a flag for each
        points = [a[j]] + list(samples[start:start + n]) + [b[j]]
        flags = [bool(in_a[j])] + list(sample_inside[start:start + n]) + [bool(in_b[j])]
        extra = extras.setdefault(key, [])
        # positions along the segment: the vertices are 0 and 1, the samples (i+1)/(n+1)
        times = [0.0] + [(i + 1) / (n + 1) for i in range(n)] + [1.0]
        k = 0
        while k < len(flags) - 1:
            if flags[k] == flags[k + 1]:
                k += 1
                continue
            boundary = bisect(points[k], points[k + 1], flags[k], merged)
            t_b = (times[k] + times[k + 1]) / 2
            extra.append((t_b, boundary, False))
            if not flags[k]:
                # the outside run ends here; the inside sample after the boundary keeps it apart
                extra.append((times[k + 1] + 1e-9, points[k + 1], True))
            k += 1

    for j in hit_ids[in_a[hit_ids] != in_b[hit_ids]]:
        j = int(j)
        key = (int(seg_part[j]), int(seg_index[j]))
        extras.setdefault(key, []).append(
            (0.5, bisect(a[j], b[j], bool(in_a[j]), merged), False))

    by_part = {}
    for (k, s), e in extras.items():
        by_part.setdefault(k, {})[s] = e
    out = []
    rows = []
    for k, (line, cs) in enumerate(contours):
        ins = inside[offsets[k]:offsets[k] + sizes[k]]
        part_extras = by_part.get(k)
        if not part_extras and not ins.any():
            out.append(shapely.LineString(cs))
            rows.append(line)
            continue
        for piece in assemble(cs, ins, part_extras or {}):
            if piece.length > 1e-9:
                out.append(piece)
                rows.append(line)

    result = cont.iloc[rows].copy()
    result['geometry'] = out
    result = gpd.GeoDataFrame(result, geometry='geometry', crs=cont.crs)
    result.to_file(args.output, layer=args.layer, driver='GPKG')
    print('%s: %d lines written' % (args.output, len(result)))


if __name__ == '__main__':
    main()
