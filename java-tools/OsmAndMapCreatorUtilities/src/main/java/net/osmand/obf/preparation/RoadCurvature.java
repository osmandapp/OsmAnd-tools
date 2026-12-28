package net.osmand.obf.preparation;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import gnu.trove.list.array.TFloatArrayList;
import gnu.trove.list.array.TIntArrayList;
import gnu.trove.list.array.TLongArrayList;
import gnu.trove.map.hash.TLongIntHashMap;
import net.osmand.osm.MapRoutingTypes;
import net.osmand.osm.MapRoutingTypes.MapRouteType;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.Way;
import net.osmand.util.MapUtils;

/**
 * Curvature class of a road, 0 (straight) .. 4 (serpentine), by the share of its length that lies in bends,
 * weighted by the bend radius (same radius steps as roadcurvature.com), on the way and 500 m of the road around it.
 * Only the ends of the ways are kept in memory: end 2 * i is the start of way i, 2 * i + 1 is its end.
 */
public class RoadCurvature {

	private static final String TAG = "curvature";

	private static final double SIMPLIFY_M = 2;
	private static final double WINDOW_M = 500;
	private static final double MIN_ROAD_M = 300;
	private static final double STRAIGHT = 1e9;
	private static final double[] RADIUS = { 30, 60, 100, 175 };
	private static final double[] WEIGHT = { 2, 1.6, 1.3, 1 };
	private static final double[] CLASS_FROM = { 0.10, 0.25, 0.45, 0.70 };

	private static final Set<String> HIGHWAYS = Set.of("trunk", "primary", "secondary", "tertiary", "unclassified");
	private static final Set<String> UNPAVED = Set.of("unpaved", "gravel", "fine_gravel", "compacted", "ground",
			"dirt", "earth", "grass", "sand", "mud", "pebblestone");

	private final TLongIntHashMap ways = new TLongIntHashMap(); // id -> index, after calculate() id -> class
	private final MapRouteType[] types = new MapRouteType[CLASS_FROM.length + 1];

	private TIntArrayList names = new TIntArrayList();
	private TFloatArrayList lengths = new TFloatArrayList();
	private TFloatArrayList bends = new TFloatArrayList();
	private TLongArrayList endPoints = new TLongArrayList();
	private TLongArrayList endNextPoints = new TLongArrayList();
	private TFloatArrayList endWeights = new TFloatArrayList();
	private TFloatArrayList endBends = new TFloatArrayList();

	public void addRoad(Way way) {
		Map<String, String> tags = way.getTags();
		if (!HIGHWAYS.contains(tags.getOrDefault("highway", "")) || tags.containsKey("junction")
				|| UNPAVED.contains(tags.getOrDefault("surface", ""))) {
			return;
		}
		List<Node> nodes = new ArrayList<>(way.getNodes());
		nodes.removeIf(Objects::isNull);
		if (nodes.size() < 2) {
			return;
		}
		int[] x = nodes.stream().mapToInt(n -> MapUtils.get31TileNumberX(n.getLongitude())).toArray();
		int[] y = nodes.stream().mapToInt(n -> MapUtils.get31TileNumberY(n.getLatitude())).toArray();
		int[] v = simplify(x, y);
		double[] radius = radiuses(x, y, v);
		int last = v.length - 1;
		double[] length = new double[v.length], bend = new double[v.length];
		for (int i = 1; i <= last; i++) {
			double edge = dist(x[v[i - 1]], y[v[i - 1]], x[v[i]], y[v[i]]);
			length[i] = length[i - 1] + edge;
			bend[i] = bend[i - 1] + edge * weight(Math.min(radius[i - 1], radius[i]));
		}
		String ref = tags.get("ref"), name = tags.get("name");
		ways.put(way.getId(), names.size());
		names.add((ref != null ? "ref " + ref : name != null ? "name " + name : tags.get("highway")).hashCode());
		lengths.add((float) length[last]);
		bends.add((float) bend[last]);
		addEnd(x, y, v[0], v[1], weight(radius[1]), at(bend, length, WINDOW_M));
		addEnd(x, y, v[last], v[last - 1], weight(radius[last - 1]), bend[last] - at(bend, length, length[last] - WINDOW_M));
	}

	private void addEnd(int[] x, int[] y, int end, int next, double weight, double bend) {
		endPoints.add(point(x[end], y[end]));
		endNextPoints.add(point(x[next], y[next]));
		endWeights.add((float) weight);
		endBends.add((float) bend);
	}

	public void addCopy(long id, long sourceId) {
		if (ways.containsKey(sourceId)) {
			ways.put(id, ways.get(sourceId));
		}
	}

	public MapRouteType getType(long id) {
		return ways.containsKey(id) ? types[ways.get(id)] : null;
	}

	public void calculate(MapRoutingTypes routeTypes) {
		TLongIntHashMap lastEnd = new TLongIntHashMap(endPoints.size(), 0.5f, -1, -1);
		int[] previousEnd = new int[endPoints.size()];
		for (int e = 0; e < previousEnd.length; e++) {
			previousEnd[e] = lastEnd.put(endPoints.get(e), e);
		}
		ways.transformValues(way -> {
			int curvature = classify(way, lastEnd, previousEnd);
			types[curvature] = routeTypes.registerRule(TAG, String.valueOf(curvature));
			return curvature;
		});
		names = null;
		lengths = bends = endWeights = endBends = null;
		endPoints = endNextPoints = null;
	}

	private int classify(int way, TLongIntHashMap lastEnd, int[] previousEnd) {
		double length = lengths.get(way), bend = bends.get(way);
		for (int end = 2 * way; end <= 2 * way + 1; end++) {
			double rest = WINDOW_M;
			int from = end, to = nextWay(from, lastEnd, previousEnd);
			while (rest > 0 && to >= 0 && to / 2 != way) {
				double l = lengths.get(to / 2);
				bend += jointBend(from, to) + (l <= rest ? bends.get(to / 2) : endBends.get(to) * rest / Math.min(l, WINDOW_M));
				length += Math.min(l, rest);
				rest -= l;
				from = to ^ 1;
				to = nextWay(from, lastEnd, previousEnd);
			}
		}
		int curvature = 0;
		while (length >= MIN_ROAD_M && curvature < CLASS_FROM.length && bend / length >= CLASS_FROM[curvature]) {
			curvature++;
		}
		return curvature;
	}

	/** The end of the way that continues the same road at this point, or -1: at a fork both must be the straightest for each other */
	private int nextWay(int end, TLongIntHashMap lastEnd, int[] previousEnd) {
		int next = straightestWay(end, lastEnd, previousEnd);
		return next >= 0 && straightestWay(next, lastEnd, previousEnd) == end ? next : -1;
	}

	private int straightestWay(int end, TLongIntHashMap lastEnd, int[] previousEnd) {
		int res = -1;
		double straightest = 0;
		for (int e = lastEnd.get(endPoints.get(end)); e >= 0; e = previousEnd[e]) {
			if (e != end && names.get(e / 2) == names.get(end / 2)) {
				double turn = turn(end, e);
				if (res < 0 || turn < straightest) {
					res = e;
					straightest = turn;
				}
			}
		}
		return res;
	}

	private double turn(int a, int b) {
		long p = endPoints.get(a), pa = endNextPoints.get(a), pb = endNextPoints.get(b);
		double in = Math.atan2((double) y(p) - y(pa), (double) x(p) - x(pa));
		double out = Math.atan2((double) y(pb) - y(p), (double) x(pb) - x(p));
		return Math.abs(Math.IEEEremainder(out - in, 2 * Math.PI));
	}

	private double jointBend(int a, int b) {
		long p = endPoints.get(a), pa = endNextPoints.get(a), pb = endNextPoints.get(b);
		if (distToSegment(x(p), y(p), x(pa), y(pa), x(pb), y(pb)) <= SIMPLIFY_M) {
			return 0;
		}
		double weight = weight(radius(x(pa), y(pa), x(p), y(p), x(pb), y(pb)));
		return Math.max(0, weight - endWeights.get(a)) * dist(x(pa), y(pa), x(p), y(p))
				+ Math.max(0, weight - endWeights.get(b)) * dist(x(pb), y(pb), x(p), y(p));
	}

	private static double weight(double radius) {
		for (int i = 0; i < RADIUS.length; i++) {
			if (radius < RADIUS[i]) {
				return WEIGHT[i];
			}
		}
		return 0;
	}

	private static double[] radiuses(int[] x, int[] y, int[] v) {
		double[] res = new double[v.length];
		Arrays.fill(res, STRAIGHT);
		for (int i = 1; i < v.length - 1; i++) {
			res[i] = radius(x[v[i - 1]], y[v[i - 1]], x[v[i]], y[v[i]], x[v[i + 1]], y[v[i + 1]]);
		}
		return res;
	}

	private static double radius(int x1, int y1, int x2, int y2, int x3, int y3) {
		double a = dist(x1, y1, x2, y2), b = dist(x2, y2, x3, y3), h = dist(x1, y1, x3, y3);
		double s = (a + b + h) / 2, q = s * (s - a) * (s - b) * (s - h);
		return q > 0 ? a * b * h / (4 * Math.sqrt(q)) : h < Math.max(a, b) ? 0 : STRAIGHT;
	}

	private static double at(double[] bend, double[] length, double p) {
		int i = 1;
		while (i < length.length - 1 && length[i] < p) {
			i++;
		}
		double edge = length[i] - length[i - 1];
		return edge == 0 ? bend[i] : bend[i - 1] + (bend[i] - bend[i - 1]) * Math.min(1, Math.max(0, (p - length[i - 1]) / edge));
	}

	private static int x(long point) {
		return (int) (point >> 32);
	}

	private static int y(long point) {
		return (int) point;
	}

	private static int[] simplify(int[] x, int[] y) {
		boolean[] keep = new boolean[x.length];
		keep[0] = keep[x.length - 1] = true;
		int count = 2;
		ArrayDeque<int[]> stack = new ArrayDeque<>();
		stack.push(new int[] { 0, x.length - 1 });
		while (!stack.isEmpty()) {
			int[] q = stack.pop();
			int far = -1;
			double max = SIMPLIFY_M;
			for (int i = q[0] + 1; i < q[1]; i++) {
				double dist = distToSegment(x[i], y[i], x[q[0]], y[q[0]], x[q[1]], y[q[1]]);
				if (dist > max) {
					max = dist;
					far = i;
				}
			}
			if (far > 0) {
				keep[far] = true;
				count++;
				stack.push(new int[] { q[0], far });
				stack.push(new int[] { far, q[1] });
			}
		}
		int[] res = new int[count];
		for (int i = 0, k = 0; i < x.length; i++) {
			if (keep[i]) {
				res[k++] = i;
			}
		}
		return res;
	}

	private static double distToSegment(int px, int py, int ax, int ay, int bx, int by) {
		double dx = (double) bx - ax, dy = (double) by - ay, l = dx * dx + dy * dy;
		double t = l == 0 ? 0 : Math.max(0, Math.min(1, (((double) px - ax) * dx + ((double) py - ay) * dy) / l));
		return dist(px, py, (int) (ax + t * dx), (int) (ay + t * dy));
	}

	private static double dist(int x1, int y1, int x2, int y2) {
		return MapUtils.squareRootDist31(x1, y1, x2, y2);
	}

	private static long point(int x, int y) {
		return ((long) x << 32) | y;
	}
}
