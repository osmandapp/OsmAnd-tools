package net.osmand.router;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

import gnu.trove.map.hash.TLongObjectHashMap;
import net.osmand.binary.RouteDataObject;
import net.osmand.data.LatLon;
import net.osmand.data.QuadRect;
import net.osmand.router.BinaryRoutePlanner.RouteSegment;
import net.osmand.router.BinaryRoutePlanner.RouteSegmentCost;
import net.osmand.router.BinaryRoutePlanner.RouteSegmentPoint;
import net.osmand.router.BinaryRoutePlanner.SegmentsComparator;
import net.osmand.router.ReachabilityGrid.Heap;
import net.osmand.shared.routing.GeneralRouterProfile;
import net.osmand.util.MapUtils;

public class ReachabilityRoads {

	public static final double ACCESS = 250;
	private static final double COST_RESERVE = 1.15;
	private static final double COST_RESERVE_SECONDS = 60;
	private static final double SIGNALS_INTERSECTION = 60;

	public static class Timing {
		private final VehicleRouter router;
		private final double secondsPerAscent;

		public Timing(RoutingContext ctx) {
			router = ctx.getRouter();
			GeneralRouterProfile profile = router.getProfile();
			secondsPerAscent = profile == GeneralRouterProfile.PEDESTRIAN ? 7.92 / router.getDefaultSpeed()
					: profile == GeneralRouterProfile.BICYCLE ? 8.2 / router.getDefaultSpeed() : 0;
		}

		double time(RouteDataObject road, int from, int to) {
			return moveTime(road, from, to) + obstacle(road, from, to);
		}

		double obstacle(RouteDataObject road, int from, int to) {
			return Math.max(0, router.defineObstacle(road, from, to < from));
		}

		double moveTime(RouteDataObject road, int from, int to) {
			double speed = router.defineVehicleSpeed(road, to > from);
			if (speed == 0) {
				speed = router.getDefaultSpeed();
			} else if (speed > 15) {
				speed -= (speed / 15 - 1) * 2;
			}
			double t = distance(road, from, to) / speed;
			if (secondsPerAscent > 0) {
				float[] heights = road.calculateHeightArray();
				if (2 * Math.max(from, to) + 1 < heights.length) {
					t += Math.max(0, heights[2 * to + 1] - heights[2 * from + 1]) * secondsPerAscent;
				}
			}
			return t;
		}

		static double distance(RouteDataObject road, int from, int to) {
			return MapUtils.measuredDist31(road.getPoint31XTile(from), road.getPoint31YTile(from),
					road.getPoint31XTile(to), road.getPoint31YTile(to));
		}
	}

	static class Arrival {
		float from;
		float to;
		float sinceSignal;
	}

	private final RoutingContext ctx;
	private final Timing timing;
	private final double limit;
	private final double searchReserve;
	private final long deadline;
	final Map<RouteSegment, Arrival> arrivals = new IdentityHashMap<>();
	final List<RouteSegment> reached = new ArrayList<>();
	private RouteSegmentPoint start;
	private boolean incomplete;

	public ReachabilityRoads(RoutingContext ctx, double limit, double searchReserve, long timeoutMillis) {
		this.ctx = ctx;
		this.limit = limit;
		this.searchReserve = searchReserve;
		this.deadline = System.currentTimeMillis() + timeoutMillis;
		timing = new Timing(ctx);
	}

	public boolean isIncomplete() {
		return incomplete;
	}

	public boolean search(LatLon point, RoutePlannerFrontEnd frontEnd, RouteCalculationProgress progress)
			throws IOException, InterruptedException {
		start = frontEnd.findRouteSegment(point.getLatitude(), point.getLongitude(), ctx, null);
		if (start == null) {
			return false;
		}
		ctx.config.planRoadDirection = 1;
		ctx.config.heuristicCoefficient = 0;
		ctx.dijkstraMode = 1;
		BinaryRoutePlanner planner = new BinaryRoutePlanner();
		PriorityQueue<RouteSegmentCost> queue = new PriorityQueue<>(50, new SegmentsComparator());
		TLongObjectHashMap<RouteSegment> visited = new TLongObjectHashMap<>();
		TLongObjectHashMap<RouteSegment> opposite = new TLongObjectHashMap<>();
		float lastUsefulCost = 0;
		planner.initEdgeSegment(ctx, start, true, queue, null, false);
		planner.initEdgeSegment(ctx, start, false, queue, null, false);
		while (!queue.isEmpty()) {
			ReachabilityGrid.checkCancelled(progress);
			if (System.currentTimeMillis() > deadline) {
				incomplete = true;
				break;
			}
			RouteSegmentCost next = queue.poll();
			RouteSegment segment = next.segment;
			RouteSegment parent = segment.getParentRoute();
			float departure = parent == null || parent.getRoad() == null ? 0 : arrival(parent).to;
			if (departure <= limit) {
				lastUsefulCost = next.cost;
			} else if (next.cost > lastUsefulCost * COST_RESERVE + COST_RESERVE_SECONDS) {
				break;
			}
			long id = (segment.getRoad().getId() << BinaryRoutePlanner.ROUTE_POINTS) + (segment.getSegmentStart() << 1) + (segment.isPositive() ? 1 : 0);
			if (!visited.containsKey(id) && departure <= limit * searchReserve) {
				planner.processRouteSegment(ctx, false, queue, visited, segment, opposite, null, false);
			}
		}
		for (RouteSegment s : visited.valueCollection()) {
			if (arrival(s).from <= limit) {
				reached.add(s);
			}
		}
		return true;
	}

	private Arrival arrival(RouteSegment segment) {
		ArrayDeque<RouteSegment> chain = new ArrayDeque<>();
		RouteSegment s = segment;
		Arrival last = null;
		while (s != null && s.getRoad() != null) {
			last = arrivals.get(s);
			if (last != null) {
				break;
			}
			chain.push(s);
			s = s.getParentRoute();
		}
		while (!chain.isEmpty()) {
			s = chain.pop();
			last = last == null ? startArrival(s) : nextArrival(s, last);
			arrivals.put(s, last);
		}
		return last;
	}

	private Arrival startArrival(RouteSegment s) {
		Arrival a = new Arrival();
		double full = Timing.distance(s.getRoad(), s.getSegmentStart(), s.getSegmentEnd()) + 0.01;
		double rest = MapUtils.measuredDist31(start.preciseX, start.preciseY, s.getEndPointX(), s.getEndPointY());
		a.to = (float) (timing.time(s.getRoad(), s.getSegmentStart(), s.getSegmentEnd()) * Math.min(1, rest / full));
		a.sinceSignal = ReachabilityGrid.NONE;
		return a;
	}

	private Arrival nextArrival(RouteSegment s, Arrival prev) {
		RouteDataObject road = s.getRoad();
		int from = s.getSegmentStart(), to = s.getSegmentEnd();
		Arrival a = new Arrival();
		a.from = prev.to;
		a.sinceSignal = prev.sinceSignal + (float) Timing.distance(road, from, to);
		double obstacle = timing.obstacle(road, from, to);
		if (obstacle > 0 && road.hasTrafficLightAt(from)) {
			if (a.sinceSignal >= SIGNALS_INTERSECTION) {
				a.sinceSignal = 0;
			} else {
				obstacle = 0;
			}
		}
		a.to = (float) (a.from + timing.moveTime(road, from, to) + obstacle);
		return a;
	}

	public QuadRect bbox31() {
		QuadRect box = new QuadRect(start.preciseX, start.preciseY, start.preciseX, start.preciseY);
		for (RouteSegment s : reached) {
			box.left = Math.min(box.left, Math.min(s.getStartPointX(), s.getEndPointX()));
			box.right = Math.max(box.right, Math.max(s.getStartPointX(), s.getEndPointX()));
			box.top = Math.min(box.top, Math.min(s.getStartPointY(), s.getEndPointY()));
			box.bottom = Math.max(box.bottom, Math.max(s.getStartPointY(), s.getEndPointY()));
		}
		return box;
	}

	static boolean canStop(RouteDataObject road) {
		String highway = road.getHighway();
		return !road.tunnel() && !"motorway".equals(highway) && !"motorway_link".equals(highway)
				&& !"ferry".equals(road.getValue("route"));
	}

	public float[] rasterize(ReachabilityGrid g, RouteCalculationProgress progress) throws InterruptedException {
		float[] time = new float[g.size()];
		float[] left = new float[g.size()];
		Arrays.fill(time, ReachabilityGrid.NONE);
		float access = (float) (ACCESS / ReachabilityWalk.SPEED);
		Heap q = new Heap();
		for (RouteSegment s : reached) {
			if (!canStop(s.getRoad())) {
				continue;
			}
			Arrival a = arrivals.get(s);
			double c0 = g.col31(s.getStartPointX()), r0 = g.row31(s.getStartPointY());
			double c1 = g.col31(s.getEndPointX()), r1 = g.row31(s.getEndPointY());
			int n = (int) Math.ceil(Math.hypot(c1 - c0, r1 - r0) * 2) + 1;
			for (int i = 0; i <= n; i++) {
				double f = (double) i / n;
				float t = (float) (a.from + (a.to - a.from) * f);
				int c = (int) Math.floor(c0 + (c1 - c0) * f), r = (int) Math.floor(r0 + (r1 - r0) * f);
				if (t <= limit && g.in(c, r) && t < time[g.idx(c, r)]) {
					time[g.idx(c, r)] = t;
					left[g.idx(c, r)] = access;
					q.add(t, g.idx(c, r));
				}
			}
		}
		int steps = 0;
		while (!q.isEmpty()) {
			if ((++steps & 0xffff) == 0) {
				ReachabilityGrid.checkCancelled(progress);
			}
			long top = q.poll();
			int k = Heap.value(top);
			if (Heap.key(top) > time[k]) {
				continue;
			}
			int c = k % g.w, r = k / g.w;
			for (int nr = Math.max(0, r - 1); nr <= Math.min(g.h - 1, r + 1); nr++) {
				for (int nc = Math.max(0, c - 1); nc <= Math.min(g.w - 1, c + 1); nc++) {
					int n = g.idx(nc, nr);
					if (n == k || (g.block[n] & ReachabilityGrid.BLOCK_WATER) != 0) {
						continue;
					}
					float d = (float) ((nc == c || nr == r ? 1 : Math.sqrt(2)) * g.res * g.scale[r] / ReachabilityWalk.SPEED);
					if (d <= left[k] && time[k] + d <= limit && time[k] + d < time[n]) {
						time[n] = time[k] + d;
						left[n] = left[k] - d;
						q.add(time[n], n);
					}
				}
			}
		}
		return time;
	}
}
