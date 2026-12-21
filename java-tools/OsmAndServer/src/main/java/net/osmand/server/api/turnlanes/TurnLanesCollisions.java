package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunStep;

/**
 * Proofs of impossibility, without a solver: every arrow of turn:lanes is given one of the roads ahead, the exits,
 * and the exact set of the exits each arrow can have is found by a search over all the ways to give them. What no
 * way allows is a collision: of the data of the place, or of what a build said there.
 * <p>
 * The roads ahead are the corridor: the steps from this one while the road has the same turn:lanes, then up to
 * {@link #GAP_M} on. The exits are, left to right: the U-turn, the roads to the left, the route on (Z), the roads to
 * the right. The axioms: an arrow leads to an exit of its side ({@link #GEO_DEG} of tolerance), arrows keep the order
 * of the lanes, two arrows of one lane or two different arrows never share an exit unless the marking goes on along
 * it. Left-hand traffic is mirrored: its lanes and angles are turned into right-hand ones.
 * <p>
 * The same model is the prototype of D:\Projects\git\Osmand\turn-lanes\turn-lanes-solver-review.md; the test reads
 * its answers.
 */
public final class TurnLanesCollisions {

	static final double GEO_DEG = 10, TURN_DEG = 30, BACK_DEG = 170, THROUGH_DEG = 70, U_TURN_DEG = 120;
	/** the corridor ends that far after the marking, once a road has been seen; with none, at FAR_M */
	static final double GAP_M = 50, FAR_M = 150;
	/** a lane alone for the route is not demanded when the route turns again that soon */
	static final double NEXT_TURN_M = 400;
	/** a lane to a side is right when the route turns there that soon, with no road to that side before */
	static final double PREPARE_M = 150;
	static final int CORRIDOR_STEPS = 14, AHEAD_STEPS = 30;

	public enum Code {
		/** data: an arrow has no road it may lead to */
		NO_EXIT,
		/** data: the only roads an arrow may lead to are ones that may not be entered */
		NO_ENTRY,
		/** data: every arrow has a road, but not in the order of the lanes */
		ORDER,
		/** data: turn:lanes has another number of lanes than lanes or lanes:forward */
		LANE_COUNT,
		/** answer: a lane is marked, but none of its arrows can lead where the route goes */
		ACTIVE_IMPOSSIBLE,
		/** answer: the lane can lead only where the route goes, and it is not marked while another one that can is */
		FORCED_INACTIVE,
		/** answer: a lane must lead where the route goes, and no marked one can */
		NO_LANE_FOR_ROUTE,
		/** answers of two trips: the route to the left is given a lane to the right of one of the route to the right */
		CROSSING
	}

	/**
	 * PROOF: holds even when a lane only has to lead past the node of the step; LEAD: only to the corridor's end, or
	 * two routes that share two lanes or more, as at a fork
	 */
	public enum Level {
		PROOF, LEAD
	}

	/** of the data of the place, the same for every run: kept per dataset */
	public static boolean isData(Code c) {
		return c.ordinal() <= Code.LANE_COUNT.ordinal();
	}

	/** lane: 0 is the leftmost, null for the place; stage: the first one of the trace with it; other: a step of CROSSING */
	public record Collision(long stepId, Code code, Integer lane, Level level, String stage, Long other) {
	}

	static final List<String> DIRECTIONS = List.of("TU", "TSHL", "TL", "TSLL", "C", "TSLR", "TR", "TSHR", "TRU");
	private static final int THROUGH = DIRECTIONS.indexOf("C");
	private static final Set<String> ONEWAY = Set.of("yes", "true", "1", "-1");
	private static final Map<String, String> TAG = Map.of("reverse", "TU", "sharp_left", "TSHL", "left", "TL",
			"slight_left", "TSLL", "through", "C", "slight_right", "TSLR", "right", "TR", "sharp_right", "TSHR");

	/** a road the lanes may lead to; angles: the ones it may be taken at, Z has those of all its nodes */
	record Exit(double[] angles, int node, boolean open, boolean z, boolean u) {
	}

	/** the place from a step on, mirrored for left-hand traffic: arrows by lane left to right, exits left to right */
	static final class Place {
		final String tag;
		final boolean leftSide;
		/** per lane the directions, ORDER indexes, empty for a lane with none */
		final List<int[]> lanes;
		final List<Exit> exits;
		/** the roads that may not be entered */
		final List<Exit> noEntry;
		final int z;
		/** the steps from the one of the place, at most AHEAD_STEPS */
		final List<JsonObject> ahead;
		/** steps of the corridor */
		final int end;

		private Place(String tag, boolean leftSide, List<Exit> exits, List<Exit> noEntry, int z, List<JsonObject> ahead,
		              int end) {
			this.tag = tag;
			this.leftSide = leftSide;
			this.lanes = lanes(tag, leftSide);
			this.exits = exits;
			this.noEntry = noEntry;
			this.z = z;
			this.ahead = ahead;
			this.end = end;
		}

		double angle(JsonObject o, String key, double none) {
			return TurnLanesCollisions.angle(o, key, none, leftSide);
		}

		/** the real index of a lane */
		int lane(int i) {
			return leftSide ? lanes.size() - 1 - i : i;
		}
	}

	/** what a trip is checked with: the places and the answers to the different exits of each, for {@link #crossings} */
	private final Map<String, Map<Long, Answer>> answers = new HashMap<>();

	/** ahead: the nodes the route comes to within GAP_M */
	private record Answer(long stepId, double angle, boolean[] active, Set<String> ahead) {
	}

	// ---------------------------------------------------------------- the place

	/** null when the step has no turn:lanes */
	static Place place(List<JsonObject> trip, int from, boolean leftSide) {
		JsonObject first = trip.get(from);
		String tag = str(first.getAsJsonObject("in"), "turn:lanes");
		if (tag == null) {
			return null;
		}
		List<JsonObject> ahead = trip.subList(from, Math.min(trip.size(), from + AHEAD_STEPS));
		List<double[]> left = new ArrayList<>(), right = new ArrayList<>();
		List<Exit> sides = new ArrayList<>();
		List<Exit> noEntry = new ArrayList<>();
		List<Double> zAngles = new ArrayList<>();
		double d = 0, ended = -1;
		boolean seen = false, zOpen = true;
		int end = 0;
		JsonObject last = first;
		for (int j = 0; j < Math.min(ahead.size(), CORRIDOR_STEPS); j++) {
			JsonObject c = ahead.get(j);
			if (ended < 0 && !tag.equals(str(c.getAsJsonObject("in"), "turn:lanes"))) {
				ended = d;
			}
			if (ended >= 0 && seen && d - ended > GAP_M) {
				zOpen = false;
				break;
			}
			if (ended >= 0 && d - ended > FAR_M) {
				break;
			}
			double angle = angle(c, "angle", 0, leftSide);
			last = c;
			zAngles.add(angle);
			zAngles.add(c.has("angle_far") ? angle(c, "angle_far", 0, leftSide) : angle);
			boolean goesOn = tag.equals(str(c.getAsJsonObject("out"), "turn:lanes"));
			for (JsonElement e : c.getAsJsonArray("attached")) {
				JsonObject a = e.getAsJsonObject();
				double aa = angle(a, "angle", 0, leftSide);
				if (Math.abs(aa) > BACK_DEG) {
					continue;
				}
				if (!a.get("can_enter").getAsBoolean()) {
					noEntry.add(new Exit(new double[] {aa}, j, false, false, false));
					continue;
				}
				sides.add(new Exit(new double[] {aa}, j, tag.equals(str(a, "turn:lanes")) && !goesOn, false, false));
				(aa < angle ? left : right).add(new double[] {j, aa, sides.size() - 1});
				seen = true;
			}
			d += c.get("length").getAsDouble();
			end = j + 1;
			if (Math.abs(angle) >= TURN_DEG && !goesOn) {
				zOpen = false;
				break;
			}
		}
		double turned = angle(last, "bearing_out", 0, leftSide) - angle(first, "bearing_in", 0, leftSide);
		zAngles.add(((turned + 540) % 360 + 360) % 360 - 180);
		left.sort(Comparator.<double[]>comparingDouble(x -> x[0]).thenComparingDouble(x -> x[1]));
		right.sort(Comparator.<double[]>comparingDouble(x -> -x[0]).thenComparingDouble(x -> x[1]));
		List<Exit> exits = new ArrayList<>();
		exits.add(new Exit(new double[] {-180}, 0, false, false, true));
		left.forEach(x -> exits.add(sides.get((int) x[2])));
		int z = exits.size();
		exits.add(new Exit(zAngles.stream().mapToDouble(Double::doubleValue).toArray(), end, zOpen, true, false));
		right.forEach(x -> exits.add(sides.get((int) x[2])));
		return new Place(tag, leftSide, exits, noEntry, z, ahead, end);
	}

	/** directions per lane; left-hand traffic as the mirror of right-hand */
	static List<int[]> lanes(String tag, boolean leftSide) {
		List<int[]> out = new ArrayList<>();
		for (String lane : tag.split("\\|", -1)) {
			Set<Integer> ds = new HashSet<>();
			for (String v : lane.split(";")) {
				String d = TAG.get(v.trim());
				if (d != null) {
					int i = DIRECTIONS.indexOf(d);
					ds.add(leftSide && i != 0 ? DIRECTIONS.size() - 1 - i : i);
				}
			}
			out.add(ds.stream().mapToInt(Integer::intValue).sorted().toArray());
		}
		if (leftSide) {
			Collections.reverse(out);
		}
		return out;
	}

	/** whether an arrow, -1 for a lane with none, may lead to an exit */
	static boolean allowed(int d, Exit e, double geo) {
		if (d < 0) {
			return !e.u();
		}
		String dir = DIRECTIONS.get(d);
		if (e.u()) {
			return dir.equals("TU") || dir.equals("TL") || dir.equals("TSHL");
		}
		if (dir.equals("TU") || dir.equals("TRU")) {
			return false;
		}
		if (e.open() || geo == 0) {
			return true;
		}
		for (double a : e.angles()) {
			boolean ok = switch (dir) {
				case "TL", "TSHL" -> a <= -geo;
				case "TSLL" -> a <= geo;
				case "C" -> Math.abs(a) <= THROUGH_DEG;
				case "TSLR" -> a >= -geo;
				default -> a >= geo;
			};
			if (ok) {
				return true;
			}
		}
		return false;
	}

	/** {lane, direction} left to right, a lane with none as one arrow of -1 */
	static int[][] arrows(List<int[]> lanes) {
		List<int[]> out = new ArrayList<>();
		for (int i = 0; i < lanes.size(); i++) {
			if (lanes.get(i).length == 0) {
				out.add(new int[] {i, -1});
			}
			for (int d : lanes.get(i)) {
				out.add(new int[] {i, d});
			}
		}
		return out.toArray(new int[0][]);
	}

	/**
	 * Per arrow the exits some way of giving all of them allows it, null when there is none. A search over the
	 * arrows left to right: a state is the exit of the last arrow and its direction, every state keeps the ones it
	 * came from, then the states that reach the end are followed back.
	 */
	static List<Set<Integer>> feasible(int[][] arrows, List<Exit> exits, double geo) {
		List<Map<Integer, Set<Integer>>> back = new ArrayList<>();
		Set<Integer> layer = Set.of(state(-1, -1));
		for (int k = 0; k < arrows.length; k++) {
			int lane = arrows[k][0], d = arrows[k][1];
			Map<Integer, Set<Integer>> next = new HashMap<>();
			for (int st : layer) {
				int l0 = st / 16 - 1, d0 = st % 16 - 1;
				for (int l = Math.max(l0, 0); l < exits.size(); l++) {
					Exit e = exits.get(l);
					if (!allowed(d, e, geo)) {
						continue;
					}
					if (l == l0 && !e.open() && (d0 >= 0 && d >= 0 && d != d0 || k > 0 && arrows[k - 1][0] == lane)) {
						continue;
					}
					next.computeIfAbsent(state(l, d >= 0 || l != l0 ? d : d0), x -> new HashSet<>()).add(st);
				}
			}
			if (next.isEmpty()) {
				return null;
			}
			back.add(next);
			layer = next.keySet();
		}
		List<Set<Integer>> poss = new ArrayList<>(Collections.nCopies(arrows.length, null));
		Set<Integer> live = layer;
		for (int k = arrows.length - 1; k >= 0; k--) {
			Set<Integer> exitsOf = new HashSet<>(), before = new HashSet<>();
			for (int st : live) {
				exitsOf.add(st / 16 - 1);
				before.addAll(back.get(k).get(st));
			}
			poss.set(k, exitsOf);
			live = before;
		}
		return poss;
	}

	private static int state(int exit, int d) {
		return (exit + 1) * 16 + d + 1;
	}

	/**
	 * What the model sees at a step of a trip, as the map is, left to right: the exits, and per lane its arrows with
	 * the exits each may lead to. roads: the exits as {angle, step}, the step 1 is the place itself; the one of the
	 * route at the last step of the marking. closed: the roads that may not be entered. null when the step has no
	 * turn:lanes.
	 */
	public static JsonObject explain(List<JsonObject> trip, int from, boolean leftSide) {
		Place p = place(trip, from, leftSide);
		if (p == null) {
			return null;
		}
		List<Integer> order = new ArrayList<>();
		for (int e = 0; e < p.exits.size(); e++) {
			order.add(leftSide ? p.exits.size() - 1 - e : e);
		}
		JsonObject out = new JsonObject();
		JsonArray exits = new JsonArray(), roads = new JsonArray(), closed = new JsonArray();
		for (int e : order) {
			Exit x = p.exits.get(e);
			exits.add(name(x, leftSide));
			roads.add(x.z() ? road(p.angle(p.ahead.get(p.end - 1), "angle", 0), p.end, leftSide)
					: road(x.angles()[0], x.node() + 1, leftSide));
		}
		p.noEntry.forEach(x -> closed.add(road(x.angles()[0], x.node() + 1, leftSide)));
		out.add("exits", exits);
		out.add("roads", roads);
		out.add("closed", closed);
		int[][] arrows = arrows(p.lanes);
		List<Set<Integer>> poss = feasible(arrows, p.exits, GEO_DEG);
		JsonArray lanes = new JsonArray();
		for (int lane = 0; lane < p.lanes.size(); lane++) {
			JsonArray of = new JsonArray();
			for (int k = 0; k < arrows.length; k++) {
				if (arrows[k][0] != p.lane(lane)) {
					continue;
				}
				int d = arrows[k][1];
				JsonObject a = new JsonObject();
				a.addProperty("arrow", d < 0 ? "none" : DIRECTIONS.get(leftSide && d != 0 ? DIRECTIONS.size() - 1 - d : d));
				JsonArray to = new JsonArray();
				for (int e : order) {
					if (poss == null ? allowed(d, p.exits.get(e), GEO_DEG) : poss.get(k).contains(e)) {
						to.add(order.indexOf(e));
					}
				}
				a.add("exits", to);
				of.add(a);
			}
			lanes.add(of);
		}
		out.add("lanes", lanes);
		// without a way of giving them all, the exits of every arrow on its own
		out.addProperty("feasible", poss != null);
		out.addProperty("corridor", p.end);
		return out;
	}

	private static JsonObject road(double angle, int step, boolean leftSide) {
		JsonObject o = new JsonObject();
		o.addProperty("angle", Math.round(leftSide ? -angle : angle));
		o.addProperty("step", step);
		return o;
	}

	/** "U-turn", "on" for Z, "-85° step 2" for a road at a later step of the corridor; open: the marking goes on there */
	private static String name(Exit e, boolean leftSide) {
		String name = e.u() ? "U-turn" : e.z() ? "on" : (e.angles()[0] * (leftSide ? -1 : 1) > 0 ? "+" : "")
				+ Math.round(e.angles()[0] * (leftSide ? -1 : 1)) + "°" + (e.node() > 0 ? " step " + (e.node() + 1) : "");
		return name + (e.open() ? " (open)" : "");
	}

	// ---------------------------------------------------------------- the data

	/** what is wrong with the lanes of the place whatever is said there */
	static List<Collision> data(long stepId, JsonObject in, Place p) {
		List<Collision> out = new ArrayList<>();
		if (laneCountDiffers(in)) {
			out.add(new Collision(stepId, Code.LANE_COUNT, null, null, null, null));
		}
		int[][] arrows = arrows(p.lanes);
		if (feasible(arrows, p.exits, GEO_DEG) != null) {
			return out;
		}
		Map<Integer, Code> lost = new LinkedHashMap<>();
		for (int[] a : arrows) {
			if (p.exits.stream().noneMatch(e -> allowed(a[1], e, GEO_DEG))) {
				boolean noEntry = p.noEntry.stream().anyMatch(x -> allowed(a[1], x, GEO_DEG));
				lost.merge(a[0], noEntry ? Code.NO_ENTRY : Code.NO_EXIT, (x, y) -> x == Code.NO_EXIT ? x : y);
			}
		}
		lost.forEach((lane, code) -> out.add(new Collision(stepId, code, p.lane(lane), null, null, null)));
		if (lost.isEmpty()) {
			out.add(new Collision(stepId, Code.ORDER, null, null, null, null));
		}
		return out;
	}

	/**
	 * lanes or lanes:forward against turn:lanes without the lane both directions share, which the map creator writes
	 * at its edge
	 */
	private static boolean laneCountDiffers(JsonObject in) {
		boolean oneway = ONEWAY.contains(str(in, "oneway"));
		String lanes = str(in, oneway ? "lanes" : "lanes:forward");
		if (lanes == null || !lanes.matches("\\d{1,2}")) {
			return false;
		}
		String shared = oneway ? null : str(in, "turn:lanes:both_ways");
		int turn = str(in, "turn:lanes").split("\\|", -1).length - ("left".equals(shared) || "right".equals(shared) ? 1 : 0);
		return turn != Integer.parseInt(lanes);
	}

	// ---------------------------------------------------------------- the answers

	/**
	 * What an answer, "TL|+C|+C", says that no way of giving the arrows allows: {code, real lane, -1 for the place};
	 * null when it cannot be checked, as when it shows other arrows than turn:lanes: then it is about the lanes of
	 * another road. weak: a lane only has to lead past the node of the step.
	 */
	static List<int[]> check(String answer, Place p, boolean weak) {
		boolean[] active = active(answer, p);
		if (active == null || !sameArrows(answer, p.tag)) {
			return null;
		}
		int[][] arrows = arrows(p.lanes);
		List<Set<Integer>> poss = feasible(arrows, p.exits, GEO_DEG);
		if (poss == null) {
			return null;
		}
		Exit z = p.exits.get(p.z);
		boolean[] can = new boolean[active.length], must = new boolean[active.length];
		for (int k = 0; k < arrows.length; k++) {
			int lane = arrows[k][0];
			for (int e : poss.get(k)) {
				Exit x = p.exits.get(e);
				can[lane] |= e == p.z || weak && !x.u() && x.node() > 0;
			}
			must[lane] |= arrows[k][1] >= 0 && poss.get(k).equals(Set.of(p.z)) && !z.open()
					&& Math.abs(z.angles()[z.angles().length - 1]) < U_TURN_DEG;
		}
		List<int[]> out = new ArrayList<>();
		boolean anyMust = false, served = false;
		for (int i = 0; i < active.length; i++) {
			anyMust |= must[i];
			served |= active[i] && (must[i] || can[i]);
			if (active[i] && !can[i] && !prepares(p, p.lanes.get(i))) {
				out.add(new int[] {Code.ACTIVE_IMPOSSIBLE.ordinal(), p.lane(i)});
			}
		}
		if (anyMust && !served) {
			out.add(new int[] {Code.NO_LANE_FOR_ROUTE.ordinal(), -1});
		} else if (!turnsSoon(p)) {
			for (int i = 0; i < active.length; i++) {
				if (must[i] && !active[i]) {
					out.add(new int[] {Code.FORCED_INACTIVE.ordinal(), p.lane(i)});
				}
			}
		}
		return out;
	}

	/** per lane of the mirrored place whether it is marked; null when the answer has another number of lanes */
	private static boolean[] active(String answer, Place p) {
		boolean[] marked = marked(answer);
		if (marked == null || marked.length != p.lanes.size()) {
			return null;
		}
		boolean[] out = new boolean[marked.length];
		for (int i = 0; i < marked.length; i++) {
			out[p.lane(i)] = marked[i];
		}
		return out;
	}

	/** the arrows of every lane as in turn:lanes, a U-turn either way; a lane with none there may show any */
	private static boolean sameArrows(String answer, String tag) {
		String[] shown = answer.split("\\|", -1);
		List<int[]> tagged = lanes(tag, false);
		for (int i = 0; i < shown.length; i++) {
			Set<String> arrows = new HashSet<>();
			for (String a : shown[i].replace("+", "").split(",")) {
				arrows.add(a.equals("TRU") ? "TU" : a);
			}
			Set<String> own = new HashSet<>();
			Arrays.stream(tagged.get(i)).forEach(d -> own.add(DIRECTIONS.get(d)));
			if (!own.isEmpty() && !own.equals(arrows)) {
				return false;
			}
		}
		return true;
	}

	/** per lane left to right whether it is marked, "+"; null without lanes */
	private static boolean[] marked(String answer) {
		if (answer == null) {
			return null;
		}
		String[] lanes = answer.split("\\|", -1);
		boolean[] out = new boolean[lanes.length];
		for (int i = 0; i < lanes.length; i++) {
			out[i] = lanes[i].startsWith("+");
		}
		return out;
	}

	/** R14 of the rules: a lane all to one side is right when the route turns there soon, no road to that side before */
	private static boolean prepares(Place p, int[] lane) {
		int side = lane.length == 0 ? 0 : lane[lane.length - 1] < THROUGH ? -1 : lane[0] > THROUGH ? 1 : 0;
		if (side == 0) {
			return false;
		}
		double d = 0;
		for (JsonObject s : p.ahead) {
			if (d > PREPARE_M) {
				return false;
			}
			if (p.angle(s, "angle", 0) * side >= TURN_DEG || p.angle(s, "angle_far", 0) * side >= TURN_DEG) {
				return true;
			}
			for (JsonElement e : s.getAsJsonArray("attached")) {
				double a = p.angle(e.getAsJsonObject(), "angle", 0) * side;
				if (e.getAsJsonObject().get("can_enter").getAsBoolean() && a >= 20 && a <= BACK_DEG) {
					return false;
				}
			}
			d += s.get("length").getAsDouble();
		}
		return false;
	}

	/** whether the route turns again within NEXT_TURN_M after the corridor */
	private static boolean turnsSoon(Place p) {
		double d = 0;
		for (JsonObject s : p.ahead.subList(Math.min(p.end, p.ahead.size()), p.ahead.size())) {
			if (d > NEXT_TURN_M) {
				return false;
			}
			if (Math.abs(p.angle(s, "angle", 0)) >= TURN_DEG || Math.abs(p.angle(s, "angle_far", 0)) >= TURN_DEG) {
				return true;
			}
			d += s.get("length").getAsDouble();
		}
		return false;
	}

	// ---------------------------------------------------------------- a run

	/**
	 * The collisions of one trip: of the answers where the build gave lanes, and with data of the data at every step
	 * with turn:lanes.
	 */
	public List<Collision> trip(List<Step> steps, List<JsonObject> contexts, List<RunStep> results, boolean leftSide,
	                            boolean data) {
		Map<Long, RunStep> byStep = new HashMap<>();
		results.forEach(r -> byStep.put(r.stepId(), r));
		List<Collision> out = new ArrayList<>();
		for (int i = 0; i < steps.size(); i++) {
			Place p = place(contexts, i, leftSide);
			if (p == null) {
				continue;
			}
			long id = steps.get(i).id();
			if (data) {
				out.addAll(data(id, contexts.get(i).getAsJsonObject("in"), p));
			}
			RunStep r = byStep.get(id);
			if (r == null || r.lanes() == null) {
				continue;
			}
			out.addAll(answer(id, r, p));
			Step s = steps.get(i);
			answers.computeIfAbsent(s.inWay() + " " + s.node() + " " + p.tag, x -> new HashMap<>()).putIfAbsent(
					s.outWay(), new Answer(id, contexts.get(i).get("angle").getAsDouble(), marked(r.lanes()),
					nodesAhead(steps, contexts, i)));
		}
		return out;
	}

	private static Set<String> nodesAhead(List<Step> steps, List<JsonObject> contexts, int from) {
		Set<String> out = new HashSet<>();
		double d = contexts.get(from).get("length").getAsDouble();
		for (int i = from + 1; i < steps.size() && d <= GAP_M; i++) {
			out.add(steps.get(i).node());
			d += contexts.get(i).get("length").getAsDouble();
		}
		return out;
	}

	private static List<Collision> answer(long stepId, RunStep r, Place p) {
		List<int[]> strict = check(r.lanes(), p, false), weak = check(r.lanes(), p, true);
		List<Collision> out = new ArrayList<>();
		if (strict == null) {
			return out;
		}
		List<String[]> stages = stages(r.trace());
		for (int[] v : strict) {
			boolean proof = weak.stream().anyMatch(w -> Arrays.equals(w, v));
			String stage = null;
			for (String[] s : stages) {
				List<int[]> at = check(s[1], p, false);
				if (at != null && at.stream().anyMatch(w -> Arrays.equals(w, v))) {
					stage = s[0];
					break;
				}
			}
			out.add(new Collision(stepId, Code.values()[v[0]], v[1] < 0 ? null : v[1], proof ? Level.PROOF : Level.LEAD,
					stage, null));
		}
		return out;
	}

	/** {method, lanes} of every stage of a trace */
	private static List<String[]> stages(String trace) {
		List<String[]> out = new ArrayList<>();
		if (trace == null) {
			return out;
		}
		for (JsonElement e : TurnLanesBaseService.GSON.fromJson(trace, JsonObject.class).getAsJsonArray("stages")) {
			String instruction = e.getAsJsonArray().get(1).getAsString();
			int colon = instruction.indexOf(':');
			out.add(new String[] {e.getAsJsonArray().get(0).getAsString(), colon < 0 ? null : instruction.substring(colon + 1)});
		}
		return out;
	}

	/**
	 * After all the trips: two routes from one place to two roads, the left one given a lane to the right of a lane
	 * of the right one. One collision for a pair, at the step of the left route; a LEAD when they share two lanes.
	 * Not of two roads that meet again within GAP_M: which one is the left does not tell where the routes go from there.
	 */
	public List<Collision> crossings() {
		List<Collision> out = new ArrayList<>();
		for (Map<Long, Answer> place : answers.values()) {
			List<Answer> routes = new ArrayList<>(place.values());
			routes.sort(Comparator.comparingDouble(Answer::angle));
			for (int a = 0; a < routes.size(); a++) {
				for (int b = a + 1; b < routes.size(); b++) {
					Answer l = routes.get(a), r = routes.get(b);
					int maxLeft = last(l.active(), true), minRight = last(r.active(), false);
					if (l.active().length == r.active().length && r.angle() - l.angle() >= GEO_DEG && maxLeft >= 0 && minRight >= 0 && maxLeft > minRight
							&& Collections.disjoint(l.ahead(), r.ahead())) {
						int shared = 0;
						for (int i = 0; i < l.active().length; i++) {
							shared += l.active()[i] && r.active()[i] ? 1 : 0;
						}
						out.add(new Collision(l.stepId(), Code.CROSSING, maxLeft, shared >= 2 ? Level.LEAD : Level.PROOF,
								null, r.stepId()));
					}
				}
			}
		}
		return out;
	}

	/** the rightmost marked lane, or the leftmost one; -1 when none is */
	private static int last(boolean[] active, boolean rightmost) {
		int found = -1;
		for (int i = 0; i < active.length; i++) {
			if (active[i] && (rightmost || found < 0)) {
				found = i;
			}
		}
		return found;
	}

	/** an angle as it is on the right-hand side */
	private static double angle(JsonObject o, String key, double none, boolean leftSide) {
		return (o.has(key) ? o.get(key).getAsDouble() : none) * (leftSide ? -1 : 1);
	}

	private static String str(JsonObject o, String key) {
		return o.has(key) && !o.get(key).isJsonNull() ? o.get(key).getAsString() : null;
	}
}
