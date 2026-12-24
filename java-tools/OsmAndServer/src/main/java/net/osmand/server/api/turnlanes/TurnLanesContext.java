package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import net.osmand.binary.BinaryMapRouteReaderAdapter.RouteTypeRule;
import net.osmand.binary.ObfConstants;
import net.osmand.binary.RouteDataObject;
import net.osmand.data.LatLon;
import net.osmand.osm.MapRenderingTypes;
import net.osmand.router.BinaryRoutePlanner.RouteSegment;
import net.osmand.router.RouteResultPreparation;
import net.osmand.router.RouteSegmentResult;
import net.osmand.router.RoutingContext;
import net.osmand.util.Algorithms;
import net.osmand.util.MapUtils;

/**
 * The facts of the map about every step of a route (step.context): what the rules are read from, with
 * some more kept for the rules to come. No instruction of any build and no conclusion is in it.
 * <p>
 * A step is every move from one road to another and every node where the route passes a side road. Which of the latter
 * the route is cut at, and so may have an instruction, differs from build to build: the steps must not depend on the
 * build the dataset was made by.
 * <p>
 * Angles are in degrees, left is negative. Tags are as the map has them, the ones of the opposite direction left out.
 */
final class TurnLanesContext {

	/** a node of the route: a move from one road to the next, or past a side road */
	record Place(long inWay, long outWay, String node, JsonObject context) {
	}

	/** how far after the node the way out is looked at: at once, and past the curve of the junction */
	private static final double OUT_M = 25, FAR_FROM_M = 15, FAR_TO_M = 45;
	/** a divided road crossed, signals on the way in: that close to the node */
	private static final double DUAL_M = 50, SIGNALS_M = 50;
	private static final List<String> LANE_TAGS = List.of("bus:lanes", "psv:lanes", "access:lanes", "cycleway:lanes");
	private static final Map<Integer, String> RESTRICTIONS = Map.of(
			(int) MapRenderingTypes.RESTRICTION_NO_RIGHT_TURN, "no_right_turn",
			(int) MapRenderingTypes.RESTRICTION_NO_LEFT_TURN, "no_left_turn",
			(int) MapRenderingTypes.RESTRICTION_NO_U_TURN, "no_u_turn",
			(int) MapRenderingTypes.RESTRICTION_NO_STRAIGHT_ON, "no_straight_on",
			(int) MapRenderingTypes.RESTRICTION_ONLY_RIGHT_TURN, "only_right_turn",
			(int) MapRenderingTypes.RESTRICTION_ONLY_LEFT_TURN, "only_left_turn",
			(int) MapRenderingTypes.RESTRICTION_ONLY_STRAIGHT_ON, "only_straight_on");
	private static final Set<String> SIGNALS = Set.of("traffic_signals", "stop", "give_way");

	private final List<RouteSegmentResult> route;
	private final RoutingContext ctx;
	/** every point of the route, how far from the start it is, and that of the start of each segment */
	private final List<LatLon> points = new ArrayList<>();
	private final List<Double> passed = new ArrayList<>();
	private final double[] startAt;

	/** where a step is: the route comes by a point of in and goes on by a point of out, at the node they share */
	private record Node(int segment, RouteSegmentResult in, int inPoint, RouteSegmentResult out, int outPoint,
	                    double at) {
		/** the route goes on by the same piece of the road */
		boolean inside() {
			return in == out;
		}
	}

	private TurnLanesContext(List<RouteSegmentResult> route, RoutingContext ctx) {
		this.route = route;
		this.ctx = ctx;
		startAt = new double[route.size() + 1];
		double d = 0;
		for (int i = 0; i < route.size(); i++) {
			RouteSegmentResult s = route.get(i);
			startAt[i] = d;
			int end = s.getEndPointIndex(), dir = direction(s);
			for (int k = s.getStartPointIndex(); ; k += dir) {
				LatLon p = s.getPoint(k);
				if (points.isEmpty() || k != s.getStartPointIndex()) {
					d += points.isEmpty() ? 0 : MapUtils.getDistance(points.get(points.size() - 1), p);
					points.add(p);
					passed.add(d);
				}
				if (k == end) {
					break;
				}
			}
		}
		startAt[route.size()] = d;
	}

	/** @param ctx the context the route was calculated in: the roads that can not be entered are looked up in it */
	static List<Place> places(List<RouteSegmentResult> route, RoutingContext ctx) {
		TurnLanesContext c = new TurnLanesContext(route, ctx);
		List<Node> nodes = c.nodes();
		List<Place> places = new ArrayList<>();
		for (int i = 0; i < nodes.size(); i++) {
			places.add(c.place(nodes.get(i), i + 1 < nodes.size() ? nodes.get(i + 1).at : c.startAt[route.size()]));
		}
		return places;
	}

	/**
	 * The route as the search left it, before the turns are told on it: what {@link TurnLanesRunner} gives to a build.
	 * "x,y" of the start and of the end on their roads, "x,y" of the first point, then "road:from:to" by the ids and the
	 * points of the map; null when there was no search.
	 */
	static String route(RoutingContext ctx) {
		if (ctx.finalRouteSegment == null) {
			return null;
		}
		List<RouteSegmentResult> found = new RouteResultPreparation().convertFinalSegmentToResults(ctx, ctx.finalRouteSegment);
		RouteSegmentResult first = found.get(0);
		StringBuilder sb = new StringBuilder().append(ctx.startX).append(',').append(ctx.startY).append(' ')
				.append(ctx.targetX).append(',').append(ctx.targetY).append(' ')
				.append(first.getObject().getPoint31XTile(first.getStartPointIndex())).append(',')
				.append(first.getObject().getPoint31YTile(first.getStartPointIndex()));
		for (RouteSegmentResult s : found) {
			sb.append(' ').append(s.getObject().getId()).append(':').append(s.getStartPointIndex()).append(':')
					.append(s.getEndPointIndex());
		}
		return sb.toString();
	}

	private List<Node> nodes() {
		List<Node> nodes = new ArrayList<>();
		for (int i = 0; i < route.size(); i++) {
			RouteSegmentResult s = route.get(i);
			int start = s.getStartPointIndex(), dir = direction(s);
			if (i > 0) {
				nodes.add(new Node(i, route.get(i - 1), route.get(i - 1).getEndPointIndex(), s, start, startAt[i]));
			}
			double d = startAt[i];
			for (int k = start + dir; start != s.getEndPointIndex() && k != s.getEndPointIndex(); k += dir) {
				d += MapUtils.getDistance(s.getPoint(k - dir), s.getPoint(k));
				if (!s.getAttachedRoutes(k).isEmpty()) {
					nodes.add(new Node(i, s, k, s, k, d));
				}
			}
		}
		return nodes;
	}

	/** @param nextAt how far from the start of the route the next step is */
	private Place place(Node n, double nextAt) {
		RouteSegmentResult in = n.in, out = n.out;
		// along one piece of a road as the router looks at a node it may cut it at, between two as it looks at their ends
		float ahead = (float) Math.min(RouteSegmentResult.DIST_BEARING_DETECT, startAt[n.segment + 1] - n.at),
				behind = (float) Math.min(RouteSegmentResult.DIST_BEARING_DETECT, n.at - startAt[n.segment]);
		double bearingIn = n.inside() ? in.getBearingEnd(n.inPoint, behind) : in.getBearingEnd(), node = n.at;
		JsonObject c = new JsonObject();
		c.add("in", tags(in.getObject(), in.isForwardDirection()));
		c.add("out", tags(out.getObject(), out.isForwardDirection()));
		c.addProperty("angle", angle(bearingIn, n.inside() ? out.getBearingBegin(n.outPoint, ahead) : out.getBearingBegin()));
		c.addProperty("angle_far", angle(bearingIn, bearing(at(node + FAR_FROM_M), at(node + FAR_TO_M))));
		c.addProperty("bearing_in", Math.round(bearingIn));
		c.addProperty("bearing_out", Math.round(bearing(at(node), at(node + OUT_M))));
		c.addProperty("length", Math.round(nextAt - node));
		c.add("attached", attached(n, bearingIn));
		String dual = dual(n);
		if (dual != null) {
			c.addProperty("dual", dual);
		}
		JsonArray signals = signals(n);
		if (signals.size() > 0) {
			c.add("signals", signals);
		}
		return new Place(ObfConstants.getOsmObjectId(in.getObject()), ObfConstants.getOsmObjectId(out.getObject()),
				TurnLanesBaseService.latLon(out.getPoint(n.outPoint)), c);
	}

	// ---------------------------------------------------------------- roads

	private static JsonObject tags(RouteDataObject o, boolean forward) {
		JsonObject j = new JsonObject();
		String own = forward ? ":forward" : ":backward";
		boolean oneway = o.getOneway() != 0;
		put(j, "highway", o.getHighway());
		put(j, "name", o.getName());
		put(j, "ref", o.getRef("", false, forward));
		put(j, "junction", o.getValue("junction"));
		j.addProperty("oneway", oneway ? "yes" : "no");
		put(j, "lanes", o.getValue("lanes"));
		put(j, "lanes" + own, o.getValue("lanes" + own));
		put(j, "lanes:both_ways", o.getValue("lanes:both_ways"));
		put(j, "turn", o.getValue("turn"));
		// the plain tag of a two-way road is of nobody's direction
		put(j, "turn:lanes", oneway ? o.getValue("turn:lanes") : o.getValue("turn:lanes" + own));
		put(j, "turn:lanes:both_ways", o.getValue("turn:lanes:both_ways"));
		for (String tag : LANE_TAGS) {
			String v = o.getValue(tag + own);
			put(j, tag, v != null ? v : o.getValue(tag));
		}
		return j;
	}

	/** the other roads of the node: the ones the router takes for side roads, then the ones that only come to it */
	private JsonArray attached(Node n, double bearingIn) {
		RouteDataObject in = n.in.getObject(), out = n.out.getObject();
		List<RouteDataObject> roads = new ArrayList<>(List.of(out));
		RouteSegment first = ctx.loadRouteSegment(out.getPoint31XTile(n.outPoint), out.getPoint31YTile(n.outPoint),
				ctx.config.memoryLimitation);
		for (RouteSegment s = first; s != null; s = s.getNext()) {
			roads.add(s.getRoad());
		}
		JsonArray attached = new JsonArray();
		Set<String> seen = new HashSet<>();
		for (RouteSegmentResult r : n.out.getAttachedRoutes(n.outPoint)) {
			attached.add(road(r, bearingIn, true, restriction(n, r.getObject(), roads)));
			seen.add(r.getObject().getId() + (r.isForwardDirection() ? "+" : "-"));
		}
		for (RouteSegment s = first; s != null; s = s.getNext()) {
			RouteDataObject road = s.getRoad();
			int p = s.getSegmentStart();
			if (road.getId() == out.getId() || road.getId() == in.getId()) {
				continue;
			}
			if (p < road.getPointsLength() - 1 && seen.add(road.getId() + "+") && !sameLine(road, p + 1, n)) {
				attached.add(road(new RouteSegmentResult(road, p, road.getPointsLength() - 1), bearingIn, false, null));
			}
			if (p > 0 && seen.add(road.getId() + "-") && !sameLine(road, p - 1, n)) {
				attached.add(road(new RouteSegmentResult(road, p, 0), bearingIn, false, null));
			}
		}
		return attached;
	}

	/**
	 * The restriction that forbids the turn onto a side road, null without one: a no_* that names the road, an only_*
	 * that names another road of the node. Of the way in, or of the road before it when the way in is its via.
	 */
	private String restriction(Node n, RouteDataObject to, List<RouteDataObject> roads) {
		RouteDataObject in = n.in.getObject();
		String found = restriction(in, 0, to, roads);
		for (int i = n.segment; i >= 0 && found == null; i--) {
			RouteDataObject before = route.get(i).getObject();
			if (before.getId() != in.getId() && !(i == n.segment && !n.inside())) {
				return restriction(before, in.getId(), to, roads);
			}
		}
		return found;
	}

	private static String restriction(RouteDataObject from, long via, RouteDataObject to, List<RouteDataObject> roads) {
		for (int i = 0; i < from.getRestrictionLength(); i++) {
			if (from.getRestrictionVia(i) != via) {
				continue;
			}
			long named = from.getRestrictionId(i);
			String type = RESTRICTIONS.get(from.getRestrictionType(i));
			if (type != null && (type.startsWith("no_") ? named == to.getId()
					: named != to.getId() && roads.stream().anyMatch(r -> r.getId() == named))) {
				return type;
			}
		}
		return null;
	}

	/** @param direction whether its oneway lets in; a restriction may forbid the turn all the same */
	private static JsonObject road(RouteSegmentResult r, double bearingIn, boolean direction, String restriction) {
		RouteDataObject o = r.getObject();
		long angle = angle(bearingIn, r.getBearingBegin());
		JsonObject j = new JsonObject();
		j.addProperty("way", ObfConstants.getOsmObjectId(o));
		j.addProperty("side", side(angle));
		j.addProperty("angle", angle);
		JsonObject tags = tags(o, r.isForwardDirection());
		for (String tag : new String[] {"highway", "name", "lanes", "turn:lanes", "oneway"}) {
			if (tags.has(tag)) {
				j.add(tag, tags.get(tag));
			}
		}
		j.addProperty("can_enter", direction && restriction == null);
		put(j, "restriction", restriction);
		return j;
	}

	/** another way drawn over the route's own points */
	private static boolean sameLine(RouteDataObject road, int point, Node n) {
		return at(road, point, n.in.getObject(), n.inPoint - direction(n.in))
				|| at(road, point, n.out.getObject(), n.outPoint + direction(n.out));
	}

	private static boolean at(RouteDataObject a, int i, RouteDataObject b, int k) {
		return k >= 0 && k < b.getPointsLength() && a.getPoint31XTile(i) == b.getPoint31XTile(k)
				&& a.getPoint31YTile(i) == b.getPoint31YTile(k);
	}

	/**
	 * The name of a divided road the route crosses or turns onto here: two one-way roads of one name within
	 * {@link #DUAL_M} that run opposite ways. The route's own road is not one: driving along it is no crossing.
	 */
	private String dual(Node n) {
		LatLon node = n.out.getPoint(n.outPoint);
		int i = n.segment;
		Map<String, List<Double>> bearings = new LinkedHashMap<>();
		for (int j = Math.max(1, i - 3); j < Math.min(route.size(), i + 4); j++) {
			RouteSegmentResult s = route.get(j);
			for (int p = s.getStartPointIndex(); p != s.getEndPointIndex(); p += direction(s)) {
				if (MapUtils.getDistance(node, s.getPoint(p)) > DUAL_M) {
					continue;
				}
				for (RouteSegmentResult a : s.getAttachedRoutes(p)) {
					String name = a.getObject().getName();
					if (a.getObject().getOneway() != 0 && !Algorithms.isEmpty(name)) {
						bearings.computeIfAbsent(name, k -> new ArrayList<>()).add((double) a.getBearingBegin());
					}
				}
			}
		}
		for (Map.Entry<String, List<Double>> e : bearings.entrySet()) {
			for (double x : e.getValue()) {
				for (double y : e.getValue()) {
					if (Math.abs(MapUtils.degreesDiff(x, y)) > 150) {
						return e.getKey();
					}
				}
			}
		}
		return null;
	}

	/** traffic lights, stop and give way signs at the node and on the way to it, the nearest first */
	private JsonArray signals(Node n) {
		JsonArray out = new JsonArray();
		Set<Long> seen = new HashSet<>();
		signal(out, seen, n.out.getObject(), n.outPoint, n.out.isForwardDirection(), 0);
		double d = 0;
		int last = n.inside() ? n.segment : n.segment - 1;
		for (int j = last; j >= 0 && d <= SIGNALS_M; j--) {
			RouteSegmentResult s = route.get(j);
			int dir = direction(s);
			for (int p = j == last ? n.inPoint : s.getEndPointIndex(); d <= SIGNALS_M; p -= dir) {
				signal(out, seen, s.getObject(), p, s.isForwardDirection(), d);
				if (p == s.getStartPointIndex()) {
					break;
				}
				d += MapUtils.getDistance(s.getPoint(p), s.getPoint(p - dir));
			}
		}
		return out;
	}

	private static void signal(JsonArray out, Set<Long> seen, RouteDataObject o, int point, boolean forward,
	                           double distance) {
		int[] types = o.getPointTypes(point);
		if (types == null) {
			return;
		}
		String type = null, against = forward ? "backward" : "forward";
		for (int t : types) {
			RouteTypeRule r = o.region.quickGetEncodingRule(t);
			if (r.getTag().equals("highway") && SIGNALS.contains(r.getValue())) {
				type = r.getValue();
			} else if (r.getTag().endsWith("direction") && r.getValue().equals(against)) {
				return;
			}
		}
		if (type != null && seen.add(((long) o.getPoint31XTile(point) << 31) + o.getPoint31YTile(point))) {
			JsonObject j = new JsonObject();
			j.addProperty("type", type);
			j.addProperty("distance", Math.round(distance));
			out.add(j);
		}
	}

	// ---------------------------------------------------------------- geometry

	private static int direction(RouteSegmentResult s) {
		return s.isForwardDirection() ? 1 : -1;
	}

	private static long angle(double from, double to) {
		return Math.round(-MapUtils.degreesDiff(from, to));
	}

	private static String side(long angle) {
		return angle < 0 ? "L" : "R";
	}

	/** the point of the route that far from its start, the last one past the end */
	private LatLon at(double distance) {
		for (int i = 1; i < points.size(); i++) {
			if (passed.get(i) >= distance) {
				LatLon a = points.get(i - 1), b = points.get(i);
				double len = passed.get(i) - passed.get(i - 1);
				double k = len == 0 ? 0 : Math.max(0, (distance - passed.get(i - 1)) / len);
				return new LatLon(a.getLatitude() + (b.getLatitude() - a.getLatitude()) * k,
						a.getLongitude() + (b.getLongitude() - a.getLongitude()) * k);
			}
		}
		return points.get(points.size() - 1);
	}

	private static double bearing(LatLon a, LatLon b) {
		double lat1 = Math.toRadians(a.getLatitude()), lat2 = Math.toRadians(b.getLatitude());
		double dLon = Math.toRadians(b.getLongitude() - a.getLongitude());
		return Math.toDegrees(Math.atan2(Math.sin(dLon) * Math.cos(lat2),
				Math.cos(lat1) * Math.sin(lat2) - Math.sin(lat1) * Math.cos(lat2) * Math.cos(dLon)));
	}

	private static void put(JsonObject j, String tag, String value) {
		if (!Algorithms.isEmpty(value)) {
			j.addProperty(tag, value);
		}
	}
}
