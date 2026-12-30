package net.osmand.server.api.turnlanes;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import net.osmand.binary.RouteDataObject;
import net.osmand.data.LatLon;

import net.osmand.binary.ObfConstants;
import net.osmand.osm.MapRenderingTypes;
import net.osmand.router.BinaryRoutePlanner.RouteSegment;
import net.osmand.router.RouteResultPreparation;
import net.osmand.router.RouteSegmentResult;
import net.osmand.router.RoutingContext;
import net.osmand.server.api.turnlanes.TurnLanesContext.Place;
import net.osmand.util.MapUtils;

/**
 * The trips of a dataset of all exits: a place of another trip, the node where a road with turn:lanes comes in, is
 * driven to every road out of it, the U-turn too. A trip is that trip's route up to the node, the last
 * {@link #BEFORE_M} of it, then the road out and on, the straightest way at every end of a road, for
 * {@link #AFTER_M}: enough for the corridor of the lanes and the turn after it. No router: the route is the one asked
 * for, what the router would not drive is left out (one-way, the roads the profile does not take, the turn
 * restrictions of the node).
 */
final class TurnLanesExits {

	static final double BEFORE_M = 300, AFTER_M = 600;
	/** at the end of a road the way on is taken only if it turns less than that */
	private static final double ON_DEG = 100;
	private static final int MAX_PIECES = 60;

	/** a piece of a road, from one point to another */
	record Piece(RouteDataObject road, int from, int to) {
	}

	/** a trip to one exit: route as TurnLanesContext.route writes it, and its places */
	record Exit(long outWay, LatLon start, LatLon end, String route, List<Place> places) {
	}

	private final RoutingContext ctx;

	TurnLanesExits(RoutingContext ctx) {
		this.ctx = ctx;
	}

	/**
	 * The trips from the place, the node where route comes by inWay, to its exits, one per road and direction; empty
	 * when route does not pass it. leftSide: of the road the trips are driven on, for the turns.
	 */
	List<Exit> exits(String route, long inWay, String node, boolean leftSide) {
		List<Piece> pieces = pieces(route);
		List<Piece> before = before(pieces, inWay, node);
		List<Exit> out = new ArrayList<>();
		if (before == null) {
			return out;
		}
		Piece last = before.get(before.size() - 1);
		ctx.leftSideNavigation = leftSide;
		for (Piece first : ways(last.road(), last.to(), last.road(), last.to() > last.from() ? -1 : 1, true)) {
			List<Piece> trip = new ArrayList<>(before);
			trip.addAll(after(first));
			List<RouteSegmentResult> segments = new ArrayList<>();
			trip.forEach(p -> segments.add(new RouteSegmentResult(p.road(), p.from(), p.to())));
			List<Place> places;
			try {
				places = TurnLanesContext.places(new RouteResultPreparation().prepareResult(ctx, segments).getList(), ctx);
			} catch (IOException | RuntimeException e) {
				continue;
			}
			// the trip is the one asked for when it has the place with this road out
			long outWay = ObfConstants.getOsmObjectId(first.road());
			if (places.stream().anyMatch(p -> p.inWay() == inWay && p.node().equals(node) && p.outWay() == outWay)) {
				out.add(new Exit(outWay, point(trip.get(0).road(), trip.get(0).from()),
						point(last(trip).road(), last(trip).to()), write(trip), places));
			}
		}
		return out;
	}

	/** the pieces of a route of TurnLanesContext.route, as TurnLanesRunner finds them; null when one is not there */
	private List<Piece> pieces(String route) {
		String[] p = route.split(" ");
		String[] first = p[2].split(",");
		int x = Integer.parseInt(first[0]), y = Integer.parseInt(first[1]);
		List<Piece> out = new ArrayList<>();
		for (int i = 3; i < p.length; i++) {
			String[] r = p[i].split(":");
			long id = Long.parseLong(r[0]);
			int from = Integer.parseInt(r[1]), to = Integer.parseInt(r[2]);
			RouteDataObject road = null;
			for (RouteSegment s = ctx.loadRouteSegment(x, y, 0); s != null && road == null; s = s.getNext()) {
				road = s.getRoad().getId() == id && s.getSegmentStart() == from ? s.getRoad() : null;
			}
			if (road == null || to >= road.getPointsLength()) {
				return null;
			}
			out.add(new Piece(road, from, to));
			x = road.getPoint31XTile(to);
			y = road.getPoint31YTile(to);
		}
		return out;
	}

	/** the route up to the node, the last BEFORE_M of it; null when it does not come there by inWay, an OSM id */
	private static List<Piece> before(List<Piece> pieces, long inWay, String node) {
		if (pieces == null) {
			return null;
		}
		for (int i = 0; i < pieces.size(); i++) {
			Piece p = pieces.get(i);
			int dir = p.to() > p.from() ? 1 : -1;
			for (int k = p.from() + dir; ObfConstants.getOsmObjectId(p.road()) == inWay && k != p.to() + dir; k += dir) {
				if (TurnLanesBaseService.latLon(point(p.road(), k)).equals(node)) {
					List<Piece> out = new ArrayList<>(pieces.subList(0, i));
					out.add(new Piece(p.road(), p.from(), k));
					return trim(out);
				}
			}
		}
		return null;
	}

	/** the last BEFORE_M of the pieces, or all of them */
	private static List<Piece> trim(List<Piece> pieces) {
		double d = 0;
		for (int i = pieces.size() - 1; i >= 0; i--) {
			Piece p = pieces.get(i);
			int dir = p.to() > p.from() ? 1 : -1;
			for (int k = p.to(); k != p.from(); k -= dir) {
				d += distance(p.road(), k, k - dir);
				if (d >= BEFORE_M) {
					List<Piece> out = new ArrayList<>(pieces.subList(i, pieces.size()));
					out.set(0, new Piece(p.road(), k - dir, p.to()));
					return out;
				}
			}
		}
		return pieces;
	}

	/** from the first piece of a road out on, the straightest way at the end of every road, for AFTER_M */
	private List<Piece> after(Piece first) {
		List<Piece> out = new ArrayList<>();
		Set<Long> seen = new HashSet<>();
		RouteDataObject road = first.road();
		int from = first.from(), dir = first.to() > first.from() ? 1 : -1;
		double d = 0;
		while (out.size() < MAX_PIECES) {
			int k = from;
			while (k + dir >= 0 && k + dir < road.getPointsLength() && d < AFTER_M) {
				d += distance(road, k, k + dir);
				k += dir;
			}
			if (k == from) {
				break;
			}
			out.add(new Piece(road, from, k));
			if (d >= AFTER_M || !seen.add(((long) road.getPoint31XTile(k) << 32) | road.getPoint31YTile(k))) {
				break;
			}
			double bearing = bearing(road, k - dir, k);
			Piece next = null;
			double best = ON_DEG;
			for (Piece w : ways(road, k, road, -dir, false)) {
				double turn = Math.abs(MapUtils.degreesDiff(bearing(w.road(), w.from(), w.to()), bearing));
				if (turn < best) {
					best = turn;
					next = w;
				}
			}
			if (next == null) {
				break;
			}
			road = next.road();
			from = next.from();
			dir = next.to() > next.from() ? 1 : -1;
		}
		return out;
	}

	/**
	 * The first pieces of the roads out of a point of a road, one point long: all the ways the profile may drive on,
	 * but back the way it came, which is the U-turn when uTurn. The turn restrictions of the road in hold.
	 */
	private List<Piece> ways(RouteDataObject in, int at, RouteDataObject back, int backDir, boolean uTurn) {
		Map<String, Piece> out = new LinkedHashMap<>();
		Set<Long> here = new HashSet<>();
		List<RouteSegment> segments = new ArrayList<>();
		for (RouteSegment s = ctx.loadRouteSegment(in.getPoint31XTile(at), in.getPoint31YTile(at), 0); s != null;
				s = s.getNext()) {
			segments.add(s);
			here.add(s.getRoad().getId());
		}
		Set<Long> no = new HashSet<>(), only = new HashSet<>();
		for (int i = 0; i < in.getRestrictionLength(); i++) {
			int type = in.getRestrictionType(i);
			long to = in.getRestrictionId(i);
			if (in.getRestrictionVia(i) != 0 || !here.contains(to)) {
				continue;
			}
			(type >= MapRenderingTypes.RESTRICTION_ONLY_RIGHT_TURN ? only : no).add(to);
		}
		for (RouteSegment s : segments) {
			RouteDataObject r = s.getRoad();
			int k = s.getSegmentStart();
			if (!ctx.getRouter().acceptLine(r) || !only.isEmpty() && !only.contains(r.getId())) {
				continue;
			}
			for (int dir : new int[] {1, -1}) {
				boolean reverse = r.getId() == back.getId() && dir == backDir;
				// no_u_turn is a restriction of the road to itself: on along it is not barred
				boolean barred = no.contains(r.getId()) && (r.getId() != in.getId() || reverse);
				if (k + dir < 0 || k + dir >= r.getPointsLength() || r.getOneway() * dir < 0 || reverse && !uTurn || barred) {
					continue;
				}
				out.putIfAbsent(r.getId() + " " + k + " " + dir, new Piece(r, k, k + dir));
			}
		}
		return new ArrayList<>(out.values());
	}

	/** "x,y" of the start and of the end, "x,y" of the first point, "road:from:to" of every piece */
	private static String write(List<Piece> trip) {
		Piece first = trip.get(0), last = last(trip);
		String start = first.road().getPoint31XTile(first.from()) + "," + first.road().getPoint31YTile(first.from());
		StringBuilder sb = new StringBuilder(start).append(' ').append(last.road().getPoint31XTile(last.to())).append(',')
				.append(last.road().getPoint31YTile(last.to())).append(' ').append(start);
		trip.forEach(p -> sb.append(' ').append(p.road().getId()).append(':').append(p.from()).append(':').append(p.to()));
		return sb.toString();
	}

	private static Piece last(List<Piece> trip) {
		return trip.get(trip.size() - 1);
	}

	private static LatLon point(RouteDataObject road, int k) {
		return new LatLon(MapUtils.get31LatitudeY(road.getPoint31YTile(k)), MapUtils.get31LongitudeX(road.getPoint31XTile(k)));
	}

	private static double distance(RouteDataObject road, int a, int b) {
		return MapUtils.squareRootDist31(road.getPoint31XTile(a), road.getPoint31YTile(a), road.getPoint31XTile(b),
				road.getPoint31YTile(b));
	}

	/** degrees from the north: the map is Mercator, its angles are the true ones */
	private static double bearing(RouteDataObject road, int a, int b) {
		return Math.toDegrees(Math.atan2(road.getPoint31XTile(b) - road.getPoint31XTile(a),
				road.getPoint31YTile(a) - road.getPoint31YTile(b)));
	}
}
