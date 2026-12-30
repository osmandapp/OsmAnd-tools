package net.osmand.server.api.turnlanes;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * How far apart two turn-lanes answers are for a driver: 0 when they are the same, up to 100. The weights:
 * manoeuvre 56, lit lanes 24, arrows 15, voice 5; lanes are shares, so the number of lanes does not matter.
 *
 * Answers are strings: {@code "[MUTE] KL:+C|C,TSLR"}, {@code "TL"}, {@code ""} or {@code "none"} for no instruction.
 * An instruction only one of them has is no manoeuvre to a driver when it is muted: the lane panel is all that came or
 * went. Changed only with a new {@link TurnLanesRules#VERSION}.
 */
public final class TurnLanesDistance {

	public enum Level {
		SAME, NEGLIGIBLE, MINOR, MAJOR
	}

	/** what B did to an answer, by its distance to the expected one */
	public enum Closer {
		BETTER, SAME, WORSE
	}

	/** the components of the distance, as they add up to it */
	public record Parts(double turn, double mute, double panel, double lit, double arrows, double marks, double total) {
	}

	static final double W_TURN = 56, W_LIT = 24, W_ARROWS = 15, W_MUTE = 5;
	/** no lane panel on a road of two lanes or more; of one lane, where there is nothing to choose */
	static final double NO_PANEL = 20, NO_PANEL_1 = 5;
	/** up to it a difference is nothing to a driver (KL against TL is 10), up to SMALL a small one */
	public static final double NOTHING = 10, SMALL = 25;
	/** a difference of the distances to the expected answer that still counts as the same */
	public static final double CLOSER_MARGIN = 1;

	/** positions of the manoeuvres, by what they mean to a driver: KL - TL is small, C - TL is not */
	private static final Map<String, Double> POS = Map.ofEntries(Map.entry("C", 0.0),
			Map.entry("KL", -1.5), Map.entry("TSLL", -1.7), Map.entry("TL", -2.3), Map.entry("TSHL", -2.7),
			Map.entry("TU", -4.5), Map.entry("KR", 1.5), Map.entry("TSLR", 1.7), Map.entry("TR", 2.3),
			Map.entry("TSHR", 2.7), Map.entry("TRU", 4.5));
	/** TU and TRU both turn back: 1 apart, not 9 */
	private static final double CIRCLE = 10;
	/** a roundabout against anything else, another exit of it, off route */
	private static final double SPECIAL = 5;
	/** seen in the string, not by the driver: the answers are not the same, the difference is nothing */
	private static final double EPS = 0.02;

	private TurnLanesDistance() {
	}

	private record Lane(boolean active, List<String> arrows) {
	}

	/** turn null when there is no instruction; lanes empty without a panel */
	private record Parsed(String turn, boolean muted, List<Lane> lanes) {
	}

	private static final String ARROW = "(?:C|K[LR]|TS[LH][LR]|T[LRU]|TRU)";
	private static final Pattern ANSWER = Pattern.compile("(?:\\[MUTE] )?(?:" + ARROW + "|RN(?:DB|LB)\\d+)"
			+ "(?::\\+?" + ARROW + "(?:," + ARROW + ")*(?:\\|\\+?" + ARROW + "(?:," + ARROW + ")*)*)?");

	/** whether it is an answer as a build writes it, or "none" */
	public static boolean isAnswer(String s) {
		return s != null && (s.equals("none") || ANSWER.matcher(s).matches());
	}

	private static Parsed parse(String s) {
		s = s == null ? "" : s.strip();
		if (s.isEmpty() || s.equals("none")) {
			return new Parsed(null, true, List.of());
		}
		boolean muted = s.startsWith("[MUTE]");
		String body = s.replace("[MUTE]", "").strip();
		int colon = body.indexOf(':');
		String turn = colon < 0 ? body : body.substring(0, colon);
		String lanes = colon < 0 ? "" : body.substring(colon + 1);
		List<Lane> parsed = new ArrayList<>();
		if (!lanes.isEmpty()) {
			for (String l : lanes.split("\\|", -1)) {
				parsed.add(new Lane(l.startsWith("+"), List.of(stripPlus(l).split(",", -1))));
			}
		}
		return new Parsed(turn, muted, parsed);
	}

	private static String stripPlus(String l) {
		int i = 0;
		while (i < l.length() && l.charAt(i) == '+') {
			i++;
		}
		return l.substring(i);
	}

	static double turnGap(String a, String b) {
		a = a == null || a.isEmpty() ? "C" : a;
		b = b == null || b.isEmpty() ? "C" : b;
		if (a.equals(b)) {
			return 0;
		}
		Double pa = POS.get(a), pb = POS.get(b);
		if (pa == null || pb == null) {
			return SPECIAL;
		}
		double d = Math.abs(pa - pb);
		return Math.min(d, CIRCLE - d);
	}

	/** the cheapest pairing of the arrows of two lanes, an arrow without a pair costs lone */
	static double arrowsGap(List<String> a, List<String> b, double lone) {
		if (a.size() > b.size()) {
			List<String> t = a;
			a = b;
			b = t;
		}
		double[] best = {Double.MAX_VALUE};
		permute(a, b, new int[a.size()], new boolean[b.size()], 0, lone, best);
		return best[0] + lone * (b.size() - a.size());
	}

	private static void permute(List<String> a, List<String> b, int[] pick, boolean[] used, int k, double lone,
	                            double[] best) {
		if (k == a.size()) {
			// summed in the order of a, as the reference does
			double s = 0;
			for (int i = 0; i < a.size(); i++) {
				s += Math.min(turnGap(a.get(i), b.get(pick[i])), 2 * lone);
			}
			best[0] = Math.min(best[0], s);
			return;
		}
		for (int j = 0; j < b.size(); j++) {
			if (!used[j]) {
				used[j] = true;
				pick[k] = j;
				permute(a, b, pick, used, k + 1, lone, best);
				used[j] = false;
			}
		}
	}

	/** edit distance of two lane panels; the pairs it took, a missing lane null */
	private static List<Lane[]> align(List<Lane> a, List<Lane> b) {
		int n = a.size(), m = b.size();
		double[][] cost = new double[n + 1][m + 1];
		int[][] move = new int[n + 1][m + 1];
		for (int i = n; i >= 0; i--) {
			for (int j = m; j >= 0; j--) {
				if (i == n && j == m) {
					continue;
				}
				// the reference takes the first of the cheapest: pair, then a lane of a, then a lane of b
				double c = Double.MAX_VALUE;
				int mv = -1;
				if (i < n && j < m) {
					c = cost[i + 1][j + 1] + laneGap(a.get(i), b.get(j));
					mv = 0;
				}
				if (i < n && cost[i + 1][j] + 0.6 < c) {
					c = cost[i + 1][j] + 0.6;
					mv = 1;
				}
				if (j < m && cost[i][j + 1] + 0.6 < c) {
					c = cost[i][j + 1] + 0.6;
					mv = 2;
				}
				cost[i][j] = c;
				move[i][j] = mv;
			}
		}
		List<Lane[]> pairs = new ArrayList<>();
		int i = 0, j = 0;
		while (i < n || j < m) {
			switch (move[i][j]) {
				case 0 -> pairs.add(new Lane[] {a.get(i++), b.get(j++)});
				case 1 -> pairs.add(new Lane[] {a.get(i++), null});
				default -> pairs.add(new Lane[] {null, b.get(j++)});
			}
		}
		return pairs;
	}

	private static double laneGap(Lane x, Lane y) {
		return 0.3 * arrowsGap(x.arrows, y.arrows, 1.5) + (x.active != y.active ? 1 : 0) * 0.2;
	}

	public static double driver(String s1, String s2) {
		return parts(s1, s2).total;
	}

	/** the distance and what it is made of */
	public static Parts parts(String s1, String s2) {
		Parsed p1 = parse(s1), p2 = parse(s2);
		if (p1.equals(p2)) {
			return new Parts(0, 0, 0, 0, 0, 0, 0);
		}
		// equal alignments are chosen between by the order, so the order must not depend on the caller
		String a = s1 == null ? "" : s1, b = s2 == null ? "" : s2;
		if (a.compareTo(b) > 0) {
			Parsed t = p1;
			p1 = p2;
			p2 = t;
		}
		boolean oneSided = (p1.turn == null) != (p2.turn == null);
		double turn = oneSided && p1.muted && p2.muted ? 0 : W_TURN * Math.min(1, turnGap(p1.turn, p2.turn) / 4.5);
		double mute = p1.muted != p2.muted ? W_MUTE : 0;
		double marks = 100 * EPS * (oneSided ? 1 : 0) / 10;
		double total = turn + mute + marks;
		List<Lane> l1 = p1.lanes, l2 = p2.lanes;
		if (l1.isEmpty() != l2.isEmpty()) {
			double panel = (l1.isEmpty() ? l2 : l1).size() == 1 ? NO_PANEL_1 : NO_PANEL;
			return new Parts(turn, mute, panel, 0, 0, marks, round1(total + panel));
		}
		if (l1.isEmpty()) {
			return new Parts(turn, mute, 0, 0, 0, marks, round1(total));
		}
		// the lanes are matched by their arrows first, so the share of lit ones is taken over the same lanes
		List<Lane[]> pairs = align(l1, l2);
		int union = 0;
		double same = 0;
		for (Lane[] p : pairs) {
			boolean x = p[0] != null && p[0].active, y = p[1] != null && p[1].active;
			if (x || y) {
				union++;
			}
			if (x && y) {
				// a lane lit in both counts as the same only as far as the same arrow is highlighted in it
				same += 1 - Math.min(1, turnGap(p[0].arrows.get(0), p[1].arrows.get(0)) / 4.5);
			}
		}
		double lit = 0;
		if (union > 0) {
			lit = W_LIT * (1 - same / union);
			total += lit;
		}
		double share = 0;
		boolean arrowsDiffer = false;
		for (Lane[] p : pairs) {
			if (p[0] == null || p[1] == null) {
				share += 1;
			} else {
				share += Math.min(1, arrowsGap(p[0].arrows, p[1].arrows, 1.5)
						/ (2.25 * Math.max(p[0].arrows.size(), p[1].arrows.size())));
				arrowsDiffer |= !p[0].arrows.equals(p[1].arrows);
			}
		}
		double arrows = W_ARROWS * share / pairs.size();
		total += arrows;
		if (arrowsDiffer) {
			double eps = 100 * EPS / 10;
			marks += eps;
			total += eps;
		}
		return new Parts(turn, mute, 0, lit, arrows, marks, round1(total));
	}

	/** Python's round(x, 1): half to even, on the exact value of the double */
	private static double round1(double x) {
		x = Math.min(x, 100); // the marks of a difference that is everything else already
		return new BigDecimal(x).setScale(1, RoundingMode.HALF_EVEN).doubleValue();
	}

	public static Level level(double d) {
		return d == 0 ? Level.SAME : d <= NOTHING ? Level.NEGLIGIBLE : d <= SMALL ? Level.MINOR : Level.MAJOR;
	}

	/** BETTER when B is closer to the expected answer than A by more than the margin */
	public static Closer closer(String expected, String a, String b) {
		double da = driver(expected, a), db = driver(expected, b);
		return Math.abs(da - db) <= CLOSER_MARGIN ? Closer.SAME : db < da ? Closer.BETTER : Closer.WORSE;
	}
}
