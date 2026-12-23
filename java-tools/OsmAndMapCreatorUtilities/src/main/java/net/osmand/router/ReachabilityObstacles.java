package net.osmand.router;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.MapIndex;
import net.osmand.binary.BinaryMapIndexReader.SearchRequest;
import net.osmand.binary.BinaryMapIndexReader.TagValuePair;
import net.osmand.data.QuadRect;

public class ReachabilityObstacles {

	private enum Kind { WATER, RIVER, WAY }

	private final ReachabilityGrid g;

	public ReachabilityObstacles(ReachabilityGrid g) {
		this.g = g;
	}

	private static Kind kind(TagValuePair t) {
		if (t == null || t.tag == null) {
			return null;
		}
		switch (t.tag) {
			case "natural":
				return "water".equals(t.value) || "coastline".equals(t.value) ? Kind.WATER : null;
			case "waterway":
				return "riverbank".equals(t.value) ? Kind.WATER
						: "river".equals(t.value) || "canal".equals(t.value) ? Kind.RIVER : null;
			case "highway":
				return "motorway".equals(t.value) || "motorway_link".equals(t.value) ? Kind.WAY : null;
			case "railway":
				return "rail".equals(t.value) ? Kind.WAY : null;
			default:
				return null;
		}
	}

	public void load(Collection<BinaryMapIndexReader> readers, int zoom, boolean ways, RouteCalculationProgress progress)
			throws IOException, InterruptedException {
		QuadRect box = g.bbox31();
		for (BinaryMapIndexReader reader : readers) {
			ReachabilityGrid.checkCancelled(progress);
			SearchRequest<BinaryMapDataObject> request = BinaryMapIndexReader.buildSearchRequest((int) box.left,
					(int) box.right, (int) box.top, (int) box.bottom, zoom, (types, index) -> {
						for (int i = 0; i < types.size(); i++) {
							Kind k = kind(index.decodeType(types.get(i)));
							if (k != null && (ways || k != Kind.WAY)) {
								return true;
							}
						}
						return false;
					});
			for (BinaryMapDataObject o : reader.searchMapIndex(request)) {
				add(o, ways);
			}
		}
	}

	private void add(BinaryMapDataObject o, boolean ways) {
		MapIndex index = o.getMapIndex();
		Kind kind = null;
		for (int type : o.getTypes()) {
			kind = kind == null ? kind(index.decodeType(type)) : kind;
		}
		boolean tunnel = has(o, "tunnel"), bridge = has(o, "bridge");
		if (kind == Kind.WATER && o.isArea()) {
			fill(o);
		} else if (kind == Kind.RIVER && !tunnel) {
			line(o, ReachabilityGrid.BLOCK_WATER);
		} else if (kind == Kind.WAY && ways && !tunnel && !bridge) {
			line(o, ReachabilityGrid.BLOCK_WAY);
		}
	}

	private static boolean has(BinaryMapDataObject o, String tag) {
		return "yes".equals(o.getAdditionalTagValue(tag));
	}

	private void mark(int c, int r, int bit) {
		if (g.in(c, r)) {
			g.block[g.idx(c, r)] |= bit;
		}
	}

	private void line(BinaryMapDataObject o, int bit) {
		for (int i = 1; i < o.getPointsLength(); i++) {
			double c0 = g.col31(o.getPoint31XTile(i - 1)), r0 = g.row31(o.getPoint31YTile(i - 1));
			double c1 = g.col31(o.getPoint31XTile(i)), r1 = g.row31(o.getPoint31YTile(i));
			if (Math.max(c0, c1) < 0 || Math.max(r0, r1) < 0 || Math.min(c0, c1) > g.w || Math.min(r0, r1) > g.h) {
				continue;
			}
			int n = (int) Math.ceil(Math.hypot(c1 - c0, r1 - r0) * 4) + 1, pc = 0, pr = 0;
			for (int k = 0; k <= n; k++) {
				int c = (int) Math.floor(c0 + (c1 - c0) * k / n), r = (int) Math.floor(r0 + (r1 - r0) * k / n);
				mark(c, r, bit);
				if (k > 0 && c != pc && r != pr) {
					mark(pc, r, bit);
				}
				pc = c;
				pr = r;
			}
		}
	}

	private void fill(BinaryMapDataObject o) {
		List<int[]> rings = new ArrayList<>();
		rings.add(o.getCoordinates());
		if (o.getPolygonInnerCoordinates() != null) {
			Collections.addAll(rings, o.getPolygonInnerCoordinates());
		}
		double top = Double.MAX_VALUE, bottom = -Double.MAX_VALUE;
		for (int i = 0; i < o.getPointsLength(); i++) {
			double r = g.row31(o.getPoint31YTile(i));
			top = Math.min(top, r);
			bottom = Math.max(bottom, r);
		}
		List<Double> xs = new ArrayList<>();
		for (int r = Math.max(0, (int) Math.floor(top)); r <= Math.min(g.h - 1, (int) Math.floor(bottom)); r++) {
			xs.clear();
			for (int[] ring : rings) {
				for (int i = 0, n = ring.length; i < n; i += 2) {
					int j = (i + 2) % n;
					double y0 = g.row31(ring[i + 1]), y1 = g.row31(ring[j + 1]);
					if ((y0 <= r + 0.5) != (y1 <= r + 0.5)) {
						double x0 = g.col31(ring[i]), x1 = g.col31(ring[j]);
						xs.add(x0 + (r + 0.5 - y0) / (y1 - y0) * (x1 - x0));
					}
				}
			}
			Collections.sort(xs);
			for (int i = 0; i + 1 < xs.size(); i += 2) {
				int to = Math.min(g.w - 1, (int) Math.floor(xs.get(i + 1) - 0.5));
				for (int c = Math.max(0, (int) Math.ceil(xs.get(i) - 0.5)); c <= to; c++) {
					mark(c, r, ReachabilityGrid.BLOCK_WATER);
				}
			}
		}
	}
}
