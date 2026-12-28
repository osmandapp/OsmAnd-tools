package net.osmand.obf.preparation;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import net.osmand.osm.MapRoutingTypes;
import net.osmand.osm.MapRoutingTypes.MapRouteType;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.Way;
import net.osmand.util.MapUtils;

/**
 * Curvature class of a road, 0 (straight) .. 4 (serpentine), by the share of its length that lies in bends,
 * weighted by the bend radius (same radius steps as roadcurvature.com). Ways of one road are joined first,
 * so a class does not depend on how the road is split into ways.
 */
public class RoadCurvature {

	public static final String TAG = "curvature";
	public static final int CLASSES = 5;

	private static final double SIMPLIFY_M = 2;
	private static final double WINDOW_M = 500;
	private static final double MIN_ROAD_M = 300;
	private static final double STRAIGHT = 1e9;
	private static final double[] RADIUS = { 30, 60, 100, 175 };
	private static final double[] WEIGHT = { 2, 1.6, 1.3, 1 };
	private static final double[] CLASS_FROM = { 0.10, 0.25, 0.45, 0.70 };
	private static final double BEND_MIN_ANGLE = 30, HAIRPIN_MIN_ANGLE = 120;
	private static final double HAIRPIN_RADIUS = 40, SHARP_RADIUS = 60;

	private static final Set<String> HIGHWAYS = Set.of("trunk", "primary", "secondary", "tertiary", "unclassified");
	private static final Set<String> UNPAVED = Set.of("unpaved", "gravel", "fine_gravel", "compacted", "ground",
			"dirt", "earth", "grass", "sand", "mud", "pebblestone");

	private final Map<Long, Road> roads = new LinkedHashMap<>();
	private final Map<Long, Long> copies = new HashMap<>();

	private static class Road {
		String key;
		int[] x, y;
		int curvature;
		MapRouteType type;
		boolean used;

		long start() {
			return point(x[0], y[0]);
		}

		long end() {
			return point(x[x.length - 1], y[y.length - 1]);
		}
	}

	public static class Bends {
		public int hairpin, sharp, smooth;
	}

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
		Road r = new Road();
		r.x = nodes.stream().mapToInt(n -> MapUtils.get31TileNumberX(n.getLongitude())).toArray();
		r.y = nodes.stream().mapToInt(n -> MapUtils.get31TileNumberY(n.getLatitude())).toArray();
		String ref = tags.get("ref"), name = tags.get("name");
		r.key = ref != null ? "ref " + ref : name != null ? "name " + name : "highway " + tags.get("highway");
		roads.put(way.getId(), r);
	}

	public void addCopy(long id, long sourceId) {
		copies.put(id, sourceId);
	}

	public MapRouteType getType(long id) {
		Road r = roads.get(copies.getOrDefault(id, id));
		return r == null ? null : r.type;
	}

	public void calculate(MapRoutingTypes routeTypes) {
		Collection<Road> all = roads.values();
		Map<Long, List<Road>> ends = new HashMap<>();
		for (Road r : all) {
			ends.computeIfAbsent(r.start(), k -> new ArrayList<>(2)).add(r);
			ends.computeIfAbsent(r.end(), k -> new ArrayList<>(2)).add(r);
		}
		for (Road r : all) {
			if (r.used) {
				continue;
			}
			r.used = true;
			LinkedList<Road> chain = new LinkedList<>();
			LinkedList<Boolean> forward = new LinkedList<>();
			chain.add(r);
			forward.add(true);
			for (boolean tail : new boolean[] { true, false }) {
				long p = tail ? r.end() : r.start();
				for (Road n = next(r, p, ends); n != null; n = next(n, p, ends)) {
					n.used = true;
					boolean startsHere = n.start() == p;
					p = startsHere ? n.end() : n.start();
					if (tail) {
						chain.addLast(n);
						forward.addLast(startsHere);
					} else {
						chain.addFirst(n);
						forward.addFirst(!startsHere);
					}
				}
			}
			classify(chain, forward);
		}
		for (Road r : all) {
			r.type = routeTypes.registerRule(TAG, String.valueOf(r.curvature));
		}
	}

	private Road next(Road from, long p, Map<Long, List<Road>> ends) {
		Road res = null;
		for (Road o : ends.get(p)) {
			if (o == from || o.used || !o.key.equals(from.key)) {
				continue;
			}
			if (res != null) {
				return null;
			}
			res = o;
		}
		return res;
	}

	private void classify(List<Road> chain, List<Boolean> forward) {
		int n = 1;
		for (Road r : chain) {
			n += r.x.length - 1;
		}
		int[] x = new int[n], y = new int[n], from = new int[chain.size() + 1];
		int k = 0, ind = 0;
		for (Road r : chain) {
			boolean fw = forward.get(ind);
			from[ind++] = Math.max(0, k - 1);
			for (int i = k == 0 ? 0 : 1; i < r.x.length; i++) {
				int j = fw ? i : r.x.length - 1 - i;
				x[k] = r.x[j];
				y[k++] = r.y[j];
			}
		}
		from[ind] = n - 1;
		double[] d = new double[n];
		for (int i = 1; i < n; i++) {
			d[i] = d[i - 1] + dist(x[i - 1], y[i - 1], x[i], y[i]);
		}
		if (d[n - 1] < MIN_ROAD_M) {
			return;
		}
		int[] v = simplify(x, y);
		double[] radius = radiuses(x, y, v);
		double[] sum = new double[v.length];
		for (int i = 1; i < v.length; i++) {
			double r = Math.min(radius[i - 1], radius[i]);
			double w = 0;
			for (int z = 0; z < RADIUS.length && w == 0; z++) {
				if (r < RADIUS[z]) {
					w = WEIGHT[z];
				}
			}
			sum[i] = sum[i - 1] + w * (d[v[i]] - d[v[i - 1]]);
		}
		ind = 0;
		for (Road r : chain) {
			double a = Math.max(0, d[from[ind]] - WINDOW_M), b = Math.min(d[n - 1], d[from[++ind]] + WINDOW_M);
			double density = (at(sum, d, v, b) - at(sum, d, v, a)) / Math.max(1, b - a);
			for (double c : CLASS_FROM) {
				if (density >= c) {
					r.curvature++;
				}
			}
		}
	}

	public static void countBends(int[] x, int[] y, Bends res) {
		if (x.length < 3) {
			return;
		}
		int[] v = simplify(x, y);
		double[] radius = radiuses(x, y, v);
		double angle = 0, min = STRAIGHT;
		for (int i = 1; i < v.length; i++) {
			double turn = i == v.length - 1 || radius[i] >= RADIUS[RADIUS.length - 1] ? 0 : turn(x, y, v[i - 1], v[i], v[i + 1]);
			if (turn == 0 || turn * angle < 0) {
				addBend(Math.abs(angle), min, res);
				angle = 0;
				min = STRAIGHT;
			}
			if (turn != 0) {
				angle += turn;
				min = Math.min(min, radius[i]);
			}
		}
	}

	private static void addBend(double angle, double radius, Bends res) {
		if (angle < BEND_MIN_ANGLE) {
			return;
		}
		if (angle >= HAIRPIN_MIN_ANGLE && radius < HAIRPIN_RADIUS) {
			res.hairpin++;
		} else if (radius < SHARP_RADIUS) {
			res.sharp++;
		} else {
			res.smooth++;
		}
	}

	private static double turn(int[] x, int[] y, int a, int b, int c) {
		double t = Math.atan2((double) y[c] - y[b], (double) x[c] - x[b])
				- Math.atan2((double) y[b] - y[a], (double) x[b] - x[a]);
		return Math.toDegrees(t > Math.PI ? t - 2 * Math.PI : t < -Math.PI ? t + 2 * Math.PI : t);
	}

	private static double[] radiuses(int[] x, int[] y, int[] v) {
		double[] res = new double[v.length];
		Arrays.fill(res, STRAIGHT);
		for (int i = 1; i < v.length - 1; i++) {
			int p = v[i - 1], c = v[i], n = v[i + 1];
			double a = dist(x[p], y[p], x[c], y[c]), b = dist(x[c], y[c], x[n], y[n]), h = dist(x[p], y[p], x[n], y[n]);
			double s = (a + b + h) / 2, q = s * (s - a) * (s - b) * (s - h);
			if (q > 0) {
				res[i] = a * b * h / (4 * Math.sqrt(q));
			} else if (h < Math.max(a, b)) {
				res[i] = 0;
			}
		}
		return res;
	}

	private static double at(double[] sum, double[] d, int[] v, double p) {
		int lo = 0, hi = v.length - 1;
		while (hi - lo > 1) {
			int c = (lo + hi) / 2;
			if (d[v[c]] <= p) {
				lo = c;
			} else {
				hi = c;
			}
		}
		double l = d[v[hi]] - d[v[lo]];
		return l == 0 ? sum[lo] : sum[lo] + (sum[hi] - sum[lo]) * Math.min(1, Math.max(0, (p - d[v[lo]]) / l));
	}

	private static int[] simplify(int[] x, int[] y) {
		return simplify(x, y, SIMPLIFY_M);
	}

	public static int[] simplify(int[] x, int[] y, double meters) {
		boolean[] keep = new boolean[x.length];
		keep[0] = keep[x.length - 1] = true;
		int count = 2;
		ArrayDeque<int[]> stack = new ArrayDeque<>();
		stack.push(new int[] { 0, x.length - 1 });
		while (!stack.isEmpty()) {
			int[] q = stack.pop();
			int far = -1;
			double max = meters;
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
