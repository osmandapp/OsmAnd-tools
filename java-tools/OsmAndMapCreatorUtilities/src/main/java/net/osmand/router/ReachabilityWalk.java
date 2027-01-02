package net.osmand.router;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import gnu.trove.list.array.TFloatArrayList;
import gnu.trove.list.array.TIntArrayList;
import gnu.trove.map.hash.TIntIntHashMap;
import gnu.trove.map.hash.TLongIntHashMap;
import gnu.trove.set.hash.TLongHashSet;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.SearchRequest;
import net.osmand.binary.BinaryMapRouteReaderAdapter.RouteRegion;
import net.osmand.binary.BinaryMapRouteReaderAdapter.RouteSubregion;
import net.osmand.binary.RouteDataObject;
import net.osmand.data.LatLon;
import net.osmand.data.QuadRect;
import net.osmand.router.ReachabilityGrid.Heap;

public class ReachabilityWalk {

	public static final double SPEED = 4 / 3.6;
	private static final double OFFROAD = 0.6;
	private static final double MAX_SLOPE = 0.84;
	private static final double ROAD_STEP_CELLS = 1.5;
	private static final double ROAD_ACCESS = 60;
	private static final int[] DC = {1, -1, 0, 0, 1, 1, -1, -1, 2, 2, -2, -2, 1, 1, -1, -1};
	private static final int[] DR = {0, 0, 1, -1, 1, -1, 1, -1, 1, -1, 1, -1, 2, -2, 2, -2};

	private final ReachabilityGrid g;
	private final boolean useGrid;
	private final boolean useBlocks;
	private final float limit;

	private final TFloatArrayList nodeCol = new TFloatArrayList();
	private final TFloatArrayList nodeRow = new TFloatArrayList();
	private final TIntArrayList nodeLinked = new TIntArrayList();
	private final TIntArrayList nodeNextInCell = new TIntArrayList();
	private final TIntArrayList nodeEdge = new TIntArrayList();
	private final TIntArrayList edgeTo = new TIntArrayList();
	private final TIntArrayList edgeNext = new TIntArrayList();
	private final TFloatArrayList edgeTime = new TFloatArrayList();
	private final TIntIntHashMap cellNode = new TIntIntHashMap(1024, 0.5f, -1, -1);
	private final TLongIntHashMap pointNode = new TLongIntHashMap(1024, 0.5f, -1, -1);

	private float[] time;
	private Heap queue;

	public ReachabilityWalk(ReachabilityGrid g, boolean useGrid, boolean useBlocks, double limit) {
		this.g = g;
		this.useGrid = useGrid;
		this.useBlocks = useBlocks;
		this.limit = (float) limit;
	}

	private boolean blocked(int k) {
		return useBlocks && g.block[k] != 0;
	}

	private int addNode(double col, double row, boolean linked) {
		int id = nodeCol.size();
		nodeCol.add((float) col);
		nodeRow.add((float) row);
		nodeLinked.add(0);
		nodeNextInCell.add(-1);
		nodeEdge.add(-1);
		if (linked) {
			link(id);
		}
		return id;
	}

	private void link(int id) {
		nodeLinked.set(id, 1);
		int c = (int) Math.floor(nodeCol.get(id)), r = (int) Math.floor(nodeRow.get(id));
		if (g.in(c, r)) {
			int cell = g.idx(c, r);
			nodeNextInCell.set(id, cellNode.get(cell));
			cellNode.put(cell, id);
		}
	}

	private void addEdge(int from, int to, double t) {
		edgeTo.add(to);
		edgeTime.add((float) t);
		edgeNext.add(nodeEdge.get(from));
		nodeEdge.set(from, edgeTo.size() - 1);
	}

	public void addRoads(RoutingContext ctx, Collection<BinaryMapIndexReader> readers, RouteCalculationProgress progress)
			throws IOException, InterruptedException {
		ReachabilityRoads.Timing timing = new ReachabilityRoads.Timing(ctx);
		TLongHashSet ids = new TLongHashSet();
		QuadRect box = g.bbox31();
		for (BinaryMapIndexReader reader : readers) {
			for (RouteRegion region : reader.getRoutingIndexes()) {
				ReachabilityGrid.checkCancelled(progress);
				SearchRequest<RouteDataObject> request = BinaryMapIndexReader.buildSearchRouteRequest((int) box.left,
						(int) box.right, (int) box.top, (int) box.bottom, null);
				List<RouteSubregion> regions = reader.searchRouteIndexTree(request, region.getSubregions());
				for (RouteSubregion sub : regions) {
					ReachabilityGrid.checkCancelled(progress);
					for (RouteDataObject road : reader.loadRouteIndexData(sub)) {
						if (road != null && ctx.getRouter().acceptLine(road) && ids.add(road.getId())) {
							addRoad(ctx, timing, road);
						}
					}
				}
			}
		}
	}

	private void addRoad(RoutingContext ctx, ReachabilityRoads.Timing timing, RouteDataObject road) {
		String bridge = road.getValue("bridge");
		boolean linked = !road.tunnel() && (bridge == null || "no".equals(bridge)) && !"ferry".equals(road.getValue("route"));
		int oneway = ctx.getRouter().isOneWay(road);
		int prev = -1;
		for (int i = 0; i < road.getPointsLength(); i++) {
			int x = road.getPoint31XTile(i), y = road.getPoint31YTile(i);
			long key = ((long) x << 31) + y;
			double c = g.col31(x), r = g.row31(y);
			int id = pointNode.get(key);
			if (id == -1) {
				id = addNode(c, r, linked);
				pointNode.put(key, id);
			} else if (linked && nodeLinked.get(id) == 0) {
				link(id);
			}
			if (i > 0) {
				double forward = timing.time(road, i - 1, i), back = timing.time(road, i, i - 1);
				double pc = nodeCol.get(prev), pr = nodeRow.get(prev);
				int parts = linked ? Math.max(1, (int) Math.ceil(Math.hypot(c - pc, r - pr) / ROAD_STEP_CELLS)) : 1;
				int last = prev;
				for (int k = 1; k <= parts; k++) {
					double f = (double) k / parts;
					int next = k == parts ? id : addNode(pc + (c - pc) * f, pr + (r - pr) * f, true);
					if (oneway >= 0) {
						addEdge(last, next, forward / parts);
					}
					if (oneway <= 0) {
						addEdge(next, last, back / parts);
					}
					last = next;
				}
			}
			prev = id;
		}
	}

	private void relax(int k, float t) {
		if (t < time[k] && t <= limit) {
			time[k] = t;
			queue.add(t, k);
		}
	}

	private void relaxCellsAround(double col, double row, float t) {
		int c0 = (int) Math.floor(col - 0.5), r0 = (int) Math.floor(row - 0.5);
		for (int r = r0; r <= r0 + 1; r++) {
			for (int c = c0; c <= c0 + 1; c++) {
				if (g.in(c, r) && !blocked(g.idx(c, r))) {
					double d = Math.hypot(c + 0.5 - col, r + 0.5 - row) * g.res * g.scale[r];
					relax(g.idx(c, r), t + (float) (d / (SPEED * OFFROAD)));
				}
			}
		}
	}

	private int nearestNode(double col, double row) {
		int res = -1;
		double best = Double.MAX_VALUE;
		for (int i = 0; i < nodeCol.size(); i++) {
			double d = Math.hypot(nodeCol.get(i) - col, nodeRow.get(i) - row);
			if (nodeLinked.get(i) == 1 && d < best) {
				best = d;
				res = i;
			}
		}
		return res;
	}

	public float[] calculate(LatLon start, RouteCalculationProgress progress) throws InterruptedException {
		int n = g.size();
		double col = g.col(start), row = g.row(start);
		time = new float[n + nodeCol.size()];
		Arrays.fill(time, ReachabilityGrid.NONE);
		queue = new Heap();
		if (useGrid) {
			relaxCellsAround(col, row, 0);
		}
		int node = nearestNode(col, row);
		if (node >= 0) {
			double d = Math.hypot(nodeCol.get(node) - col, nodeRow.get(node) - row) * g.res * g.scale[(int) row];
			relax(n + node, (float) (d / (SPEED * OFFROAD)));
		}
		int steps = 0;
		while (!queue.isEmpty()) {
			if ((++steps & 0xffff) == 0) {
				ReachabilityGrid.checkCancelled(progress);
			}
			long top = queue.poll();
			int s = Heap.value(top);
			float t = Heap.key(top);
			if (t > time[s]) {
				continue;
			}
			if (s >= n) {
				int k = s - n;
				for (int e = nodeEdge.get(k); e >= 0; e = edgeNext.get(e)) {
					relax(n + edgeTo.get(e), t + edgeTime.get(e));
				}
				if (useGrid && nodeLinked.get(k) == 1) {
					relaxCellsAround(nodeCol.get(k), nodeRow.get(k), t);
				}
			} else {
				relaxCell(s, t, n);
			}
		}
		float[] res = Arrays.copyOf(time, n);
		if (!useGrid) {
			spreadFromRoads(res, n);
		}
		return res;
	}

	private void relaxCell(int s, float t, int n) {
		int c = s % g.w, r = s / g.w;
		double m = g.res * g.scale[r];
		for (int i = 0; i < DC.length; i++) {
			int nc = c + DC[i], nr = r + DR[i];
			if (!g.in(nc, nr)) {
				continue;
			}
			int k = g.idx(nc, nr);
			if (blocked(k)) {
				continue;
			}
			if (i >= 8 && (blocked(g.idx(c + DC[i] / 2, r + DR[i] / 2)) || blocked(g.idx(nc - DC[i] / 2, nr - DR[i] / 2)))) {
				continue;
			}
			double d = (i < 4 ? 1 : i < 8 ? Math.sqrt(2) : Math.sqrt(5)) * m;
			double slope = (g.ele[k] - g.ele[s]) / d;
			if (Math.abs(slope) <= MAX_SLOPE) {
				relax(k, t + (float) (d / (SPEED * OFFROAD * Math.exp(-3.5 * Math.abs(slope + 0.05) + 0.175))));
			}
		}
		if (cellNode.isEmpty()) {
			return;
		}
		for (int nr = Math.max(0, r - 1); nr <= Math.min(g.h - 1, r + 1); nr++) {
			for (int nc = Math.max(0, c - 1); nc <= Math.min(g.w - 1, c + 1); nc++) {
				for (int id = cellNode.get(g.idx(nc, nr)); id >= 0; id = nodeNextInCell.get(id)) {
					double dx = Math.abs(nodeCol.get(id) - c - 0.5), dy = Math.abs(nodeRow.get(id) - r - 0.5);
					if (dx <= 1 && dy <= 1) {
						relax(n + id, t + (float) (Math.hypot(dx, dy) * m / (SPEED * OFFROAD)));
					}
				}
			}
		}
	}

	private void spreadFromRoads(float[] res, int n) {
		int radius = (int) Math.ceil(ROAD_ACCESS / (g.res * g.scale[g.h / 2]));
		for (int i = 0; i < nodeCol.size(); i++) {
			float t = time[n + i];
			if (t == ReachabilityGrid.NONE || nodeLinked.get(i) == 0) {
				continue;
			}
			int c = (int) Math.floor(nodeCol.get(i)), r = (int) Math.floor(nodeRow.get(i));
			for (int dr = -radius; dr <= radius; dr++) {
				for (int dc = -radius; dc <= radius; dc++) {
					if (!g.in(c + dc, r + dr)) {
						continue;
					}
					double d = Math.hypot(dc, dr) * g.res * g.scale[r + dr];
					int k = g.idx(c + dc, r + dr);
					float v = t + (float) (d / (SPEED * OFFROAD));
					if (d <= ROAD_ACCESS && (g.block[k] & ReachabilityGrid.BLOCK_WATER) == 0 && v <= limit && v < res[k]) {
						res[k] = v;
					}
				}
			}
		}
	}
}
