package net.osmand.server.api.services;

import java.util.ArrayList;
import java.util.List;

import net.osmand.binary.RouteDataObject;
import net.osmand.obf.preparation.RoadCurvature;
import net.osmand.obf.preparation.RoadCurvature.Bends;
import net.osmand.router.RouteSegmentResult;
import net.osmand.router.TurnType;

/** How curvy a route is: km per curvature class, bends by radius, and the class of every part of the line */
public class RouteCurvature {

	public final double[] meters = new double[RoadCurvature.CLASSES];
	public final Bends bends = new Bends();
	/** 0 - no curvy roads at all, 100 - the whole way is a serpentine */
	public final int score;
	/** [first point, last point, class] by the index in the route line */
	public final List<int[]> sections = new ArrayList<>();
	private transient boolean known;

	public RouteCurvature(List<RouteSegmentResult> route) {
		int point = 0;
		double all = 0, weighted = 0;
		List<int[]> line = new ArrayList<>();
		for (RouteSegmentResult r : route) {
			RouteDataObject road = r.getObject();
			String tag = road.getValue(RoadCurvature.TAG);
			known |= tag != null;
			int curvature = tag == null ? 0 : Integer.parseInt(tag);
			int start = r.getStartPointIndex(), end = r.getEndPointIndex();
			int last = point + Math.abs(end - start);
			int[] prev = sections.isEmpty() ? null : sections.get(sections.size() - 1);
			if (prev != null && prev[2] == curvature) {
				prev[1] = last;
			} else {
				sections.add(new int[] { point, last, curvature });
			}
			point = last;
			meters[curvature] += r.getDistance();
			all += r.getDistance();
			weighted += r.getDistance() * curvature;

			TurnType turn = r.getTurnType();
			boolean turned = turn != null && turn.getValue() != TurnType.C && !turn.isSkipToSpeak();
			if (turned || road.roundabout()) {
				countBends(line);
			}
			if (!road.roundabout()) {
				int dir = start < end ? 1 : -1;
				for (int i = start; i != end + dir; i += dir) {
					int[] p = { road.getPoint31XTile(i), road.getPoint31YTile(i) };
					int[] before = line.isEmpty() ? null : line.get(line.size() - 1);
					if (before == null || before[0] != p[0] || before[1] != p[1]) {
						line.add(p);
					}
				}
			}
		}
		countBends(line);
		score = all == 0 ? 0 : (int) Math.round(100 * weighted / all / (RoadCurvature.CLASSES - 1));
	}

	/** false for the maps made without the curvature tag */
	public boolean isKnown() {
		return known;
	}

	private void countBends(List<int[]> line) {
		int[] x = new int[line.size()], y = new int[line.size()];
		for (int i = 0; i < x.length; i++) {
			x[i] = line.get(i)[0];
			y[i] = line.get(i)[1];
		}
		RoadCurvature.countBends(x, y, bends);
		line.clear();
	}
}
