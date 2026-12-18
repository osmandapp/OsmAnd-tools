package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

/**
 * What a difference of two answers is sampled by: its type T1-T3, the way B changed the answer of A, the rules
 * R1-R16 about the place and the class, a leaf of the tree over them. The rules read nothing but step.context, never
 * an instruction, so they are the same for A and B.
 */
public final class TurnLanesRules {

	/**
	 * Of everything a diff is computed with: types, rules and their thresholds, the tree, {@link TurnLanesDistance}.
	 * Any change of them is a new version: estimates are comparable within one only.
	 */
	public static final int VERSION = 3;

	static final double STRAIGHT_DEG = 30, FORK_DEG = 45;
	/** a U-turn: the route is back on the same street that soon, having turned that much */
	static final double U_TURN_M = 50, U_TURN_DEG = 120, U_TURN_STARTS_DEG = 10;
	/** the next bend is prepared for from that far */
	static final double NEXT_M = 150;
	/** the bend before makes this one the second part of one manoeuvre */
	static final double PREV_M = 50;
	/** a road nearer than that to straight on, or to the way back, does not lead to a side */
	static final double SIDE_FROM_DEG = 20, SIDE_TO_DEG = 170;
	static final int MANY_LANES = 3;

	public enum DiffType {
		/** another manoeuvre, or an instruction only one of them has */
		T1,
		/** the same manoeuvre, other lanes */
		T2,
		/** only the voice */
		T3
	}

	/**
	 * How B changed the answer of A: the labels of the first fixes follow it more than the place. The lanes are
	 * compared lane by lane, the arrows of a lane as a set, so another order of them is ORDER.
	 */
	public enum Change {
		/** T1: only B has an instruction */
		ADD("Add"),
		/** T1: only A has an instruction */
		DROP("Drop"),
		/** T1: another manoeuvre */
		TURN("Turn"),
		/** T2: the same arrows, B marks the lanes of A to take and more */
		MORE("More"),
		/** T2: the same arrows, B marks some of the lanes of A to take only */
		FEWER("Fewer"),
		/** T2: the same arrows and the same lanes to take, in another order */
		ORDER("Order"),
		/** T2: other lanes or arrows, lanes only in one of them, or other lanes to take */
		LANES("Lanes");

		public final String id;

		Change(String id) {
			this.id = id;
		}

		static List<Change> of(DiffType type) {
			return switch (type) {
				case T1 -> List.of(ADD, DROP, TURN);
				case T2 -> List.of(MORE, FEWER, ORDER, LANES);
				case T3 -> List.of();
			};
		}
	}

	/** a rule or a class of the tree, as the page shows it */
	public record Title(String id, String title) {
	}

	public static final List<Title> RULES = List.of(
			new Title("R1", "Almost straight: the angle is below 30°, and it is not the start of a U-turn (R2)"),
			new Title("R2", "U-turn: the route is back on the same street within 50 m"),
			new Title("R3", "Side roads both on the left and on the right"),
			new Title("R4", "Fork: one side road, both branches below 45°"),
			new Title("R5", "A choice: a side road below 45° of the class of the way out or higher"),
			new Title("R6", "Another kind of road: onto or off a link, or a lower class"),
			new Title("R7", "The node crosses a divided road"),
			new Title("R8", "The way in has turn:lanes"),
			new Title("R9", "turn:lanes of the way in have a none or empty lane"),
			new Title("R10", "The same turn:lanes go on after the node"),
			new Title("R11", "turn:lanes have an arrow to a side without a road"),
			new Title("R12", "Another number of lanes after the node"),
			new Title("R13", "3 lanes or more on the way in"),
			new Title("R14", "Time to prepare for the next bend: within 150 m, no side roads to that side (20° to 170°) before it"),
			new Title("R15", "The second bend of one manoeuvre: another one within 50 m before"),
			new Title("R16", "Left-hand traffic"));

	/** the leaves of the tree, stored in diff.class by their expression */
	public static final List<Title> CLASSES = List.of(
			new Title("T1 & Add & R1", "Straight on, an instruction only B gives"),
			new Title("T1 & Add & !R1", "Turn, an instruction only B gives"),
			new Title("T1 & Drop & R1", "Straight on, an instruction only A gives"),
			new Title("T1 & Drop & !R1", "Turn, an instruction only A gives"),
			new Title("T1 & Turn & R1 & R5", "Straight on with a choice, another manoeuvre"),
			new Title("T1 & Turn & R1 & !R5", "Straight on without a choice, another manoeuvre"),
			new Title("T1 & Turn & !R1 & R2", "U-turn, another manoeuvre"),
			new Title("T1 & Turn & !R1 & !R2", "Turn, another manoeuvre"),
			new Title("T2 & More", "More lanes to take, the same arrows"),
			new Title("T2 & Fewer", "Fewer lanes to take, the same arrows"),
			new Title("T2 & Order", "The arrows of a lane in another order"),
			new Title("T2 & Lanes & R14", "Other lanes, a bend close ahead"),
			new Title("T2 & Lanes & !R14 & R1", "Other lanes, straight on"),
			new Title("T2 & Lanes & !R14 & !R1", "Other lanes, a turn"),
			new Title("T3 & R5", "Only the voice, where there is a choice"),
			new Title("T3 & !R5", "Only the voice, no choice"));

	private static final List<String> HIGHWAYS = List.of("motorway", "trunk", "primary", "secondary", "tertiary",
			"unclassified", "residential", "living_street", "service", "road", "track");
	private static final Set<String> LEFT = Set.of("left", "sharp_left", "slight_left", "reverse");
	private static final Set<String> RIGHT = Set.of("right", "sharp_right", "slight_right");

	private TurnLanesRules() {
	}

	/** null when the answers are the same; a turn is null when there is no instruction */
	public static DiffType diffType(String turnA, String lanesA, boolean muteA, String turnB, String lanesB,
	                                boolean muteB) {
		return !Objects.equals(turnA, turnB) ? DiffType.T1
				: !Objects.equals(lanesA, lanesB) ? DiffType.T2
				: muteA != muteB ? DiffType.T3 : null;
	}

	/** null for T3, which changes nothing but the voice */
	public static Change change(String turnA, String lanesA, String turnB, String lanesB) {
		if (!Objects.equals(turnA, turnB)) {
			return turnA == null ? Change.ADD : turnB == null ? Change.DROP : Change.TURN;
		}
		if (Objects.equals(lanesA, lanesB)) {
			return null;
		}
		if (lanesA == null || lanesB == null) {
			return Change.LANES;
		}
		String[] a = lanesA.split("\\|", -1), b = lanesB.split("\\|", -1);
		if (a.length != b.length) {
			return Change.LANES;
		}
		boolean more = false, fewer = false;
		for (int i = 0; i < a.length; i++) {
			if (!arrows(a[i]).equals(arrows(b[i]))) {
				return Change.LANES;
			}
			boolean takeA = a[i].startsWith("+"), takeB = b[i].startsWith("+");
			more |= takeB && !takeA;
			fewer |= takeA && !takeB;
		}
		return more && fewer ? Change.LANES : more ? Change.MORE : fewer ? Change.FEWER : Change.ORDER;
	}

	private static Set<String> arrows(String lane) {
		return new HashSet<>(Arrays.asList(lane.replace("+", "").split(",")));
	}

	/** the class of a difference: the leaf whose every term holds */
	public static String classOf(DiffType type, Change change, Map<String, Boolean> rules) {
		for (Title c : CLASSES) {
			if (holds(c.id(), type, change, rules)) {
				return c.id();
			}
		}
		throw new IllegalStateException("No class for " + type + " " + change + " " + rules);
	}

	static boolean holds(String expression, DiffType type, Change change, Map<String, Boolean> rules) {
		for (String term : expression.split(" & ")) {
			boolean not = term.startsWith("!");
			String id = not ? term.substring(1) : term;
			boolean value = id.matches("T\\d") ? id.equals(type.name())
					: id.startsWith("R") ? rules.get(id) : change != null && id.equals(change.id);
			if (value == not) {
				return false;
			}
		}
		return true;
	}

	/**
	 * R1-R16 of a step.
	 *
	 * @param trip step.context of every step of its trip, in order
	 * @param i    the step
	 */
	public static Map<String, Boolean> rules(List<JsonObject> trip, int i, boolean leftSide) {
		JsonObject c = trip.get(i), in = c.getAsJsonObject("in"), out = c.getAsJsonObject("out");
		double angle = num(c, "angle");
		List<JsonObject> attached = attached(c);
		boolean roadLeft = false, roadRight = false, choice = false;
		for (JsonObject a : attached) {
			double at = num(a, "angle");
			roadLeft |= at < 0;
			roadRight |= at >= 0;
			choice |= Math.abs(at) < FORK_DEG && rank(a) <= rank(out);
		}
		String turnLanes = str(in, "turn:lanes");
		Set<String> arrows = new HashSet<>();
		for (String lane : ownTurnLanes(in)) {
			arrows.addAll(Arrays.asList(lane.split(";")));
		}
		boolean toNoRoad = arrows.stream().anyMatch(LEFT::contains) && angle > -STRAIGHT_DEG && !roadLeft
				|| arrows.stream().anyMatch(RIGHT::contains) && angle < STRAIGHT_DEG && !roadRight;
		int lanesIn = lanes(in), lanesOut = lanes(out);

		Map<String, Boolean> r = new LinkedHashMap<>();
		boolean uTurn = uTurn(trip, i);
		r.put("R1", Math.abs(angle) < STRAIGHT_DEG && !uTurn);
		r.put("R2", uTurn);
		r.put("R3", roadLeft && roadRight);
		r.put("R4", attached.size() == 1 && Math.abs(angle) < FORK_DEG
				&& Math.abs(num(attached.get(0), "angle")) < FORK_DEG);
		r.put("R5", choice);
		r.put("R6", link(in) != link(out) || rank(out) > rank(in));
		r.put("R7", c.has("dual"));
		r.put("R8", turnLanes != null);
		r.put("R9", turnLanes != null && Arrays.stream(turnLanes.split("\\|", -1))
				.anyMatch(l -> l.isEmpty() || l.equals("none")));
		r.put("R10", turnLanes != null && turnLanes.equals(str(out, "turn:lanes")));
		r.put("R11", toNoRoad);
		r.put("R12", lanesIn > 0 && lanesOut > 0 && lanesIn != lanesOut);
		r.put("R13", lanesIn >= MANY_LANES);
		r.put("R14", prepareForNext(trip, i));
		r.put("R15", afterBend(trip, i));
		r.put("R16", leftSide);
		return r;
	}

	private static boolean uTurn(List<JsonObject> trip, int i) {
		JsonObject c = trip.get(i);
		if (Math.abs(num(c, "angle")) < U_TURN_STARTS_DEG) {
			return false;
		}
		String street = str(c.getAsJsonObject("in"), "name");
		double d = 0;
		for (int k = i; street != null && k < trip.size() && d <= U_TURN_M; k++) {
			JsonObject at = trip.get(k);
			double turned = Math.abs((num(at, "bearing_out") - num(c, "bearing_in") + 540) % 360 - 180);
			if (turned >= U_TURN_DEG && street.equals(str(at.getAsJsonObject("out"), "name"))) {
				return true;
			}
			d += num(at, "length");
		}
		return false;
	}

	private static boolean prepareForNext(List<JsonObject> trip, int i) {
		List<Double> roads = new ArrayList<>();
		double d = 0;
		for (int k = i; k < trip.size() && d <= NEXT_M; k++) {
			JsonObject c = trip.get(k);
			double bend = num(c, "angle");
			if (k > i && Math.abs(bend) >= STRAIGHT_DEG) {
				return roads.stream().noneMatch(a -> Math.abs(a) > SIDE_FROM_DEG && Math.abs(a) < SIDE_TO_DEG
						&& a < 0 == bend < 0);
			}
			attached(c).forEach(a -> roads.add(num(a, "angle")));
			if (c.has("between")) {
				c.getAsJsonArray("between").forEach(a -> roads.add(num(a.getAsJsonObject(), "angle")));
			}
			d += num(c, "length");
		}
		return false;
	}

	private static boolean afterBend(List<JsonObject> trip, int i) {
		double d = 0;
		for (int k = i - 1; k >= 0; k--) {
			d += num(trip.get(k), "length");
			if (d > PREV_M) {
				break;
			}
			if (Math.abs(num(trip.get(k), "angle")) >= STRAIGHT_DEG || uTurn(trip, k)) {
				return true;
			}
		}
		return false;
	}

	/** the roads of the node the route could take */
	private static List<JsonObject> attached(JsonObject c) {
		List<JsonObject> out = new ArrayList<>();
		JsonArray roads = c.getAsJsonArray("attached");
		for (JsonElement e : roads) {
			if (e.getAsJsonObject().get("can_enter").getAsBoolean()) {
				out.add(e.getAsJsonObject());
			}
		}
		return out;
	}

	/** lanes of the direction of travel, the shared middle one among them; 0 when not known */
	private static int lanes(JsonObject road) {
		String turnLanes = str(road, "turn:lanes");
		if (turnLanes != null) {
			return turnLanes.split("\\|", -1).length;
		}
		if ("yes".equals(str(road, "oneway"))) {
			return count(str(road, "lanes"));
		}
		String own = str(road, "lanes:forward");
		int n = count(own != null ? own : str(road, "lanes:backward"));
		return n > 0 && "1".equals(str(road, "lanes:both_ways")) ? n + 1 : n;
	}

	/** turn:lanes without the lane both directions share: the map creator writes it at the edge of turn:lanes */
	private static List<String> ownTurnLanes(JsonObject road) {
		String turnLanes = str(road, "turn:lanes");
		if (turnLanes == null) {
			return List.of();
		}
		List<String> lanes = Arrays.asList(turnLanes.split("\\|", -1));
		String shared = "yes".equals(str(road, "oneway")) ? null : str(road, "turn:lanes:both_ways");
		return "left".equals(shared) ? lanes.subList(1, lanes.size())
				: "right".equals(shared) ? lanes.subList(0, lanes.size() - 1) : lanes;
	}

	private static boolean link(JsonObject road) {
		String h = str(road, "highway");
		return h != null && h.endsWith("_link");
	}

	/** 0 for a motorway, the higher the smaller the road; a link is as its road */
	static int rank(JsonObject road) {
		String h = str(road, "highway");
		int i = h == null ? -1 : HIGHWAYS.indexOf(h.replace("_link", ""));
		return i < 0 ? HIGHWAYS.size() : i;
	}

	private static int count(String n) {
		return n != null && n.matches("\\d{1,2}") ? Integer.parseInt(n) : 0;
	}

	private static double num(JsonObject o, String key) {
		return o.get(key).getAsDouble();
	}

	private static String str(JsonObject o, String key) {
		return o.has(key) ? o.get(key).getAsString() : null;
	}
}
