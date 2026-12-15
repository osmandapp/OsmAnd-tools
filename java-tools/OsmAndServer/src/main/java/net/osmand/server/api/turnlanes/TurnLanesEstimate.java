package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;

import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Verdict;

/**
 * The sample of the diffs to mark, and the share of RED told from it. Pure functions of the
 * diffs.
 */
public final class TurnLanesEstimate {

	static final int SAMPLE = 50;
	static final int PER_CLASS = 2;
	/** RED up to PASS passes when the whole interval is below FAIL; from FAIL on it does not when all of it is above PASS */
	static final double PASS = 0.10, FAIL = 0.20;
	/** a RED this far apart for a driver, on a T1, is listed for a veto */
	static final double MAJOR = 25;
	/** of a 95% interval */
	private static final double Z = 1.96;

	public enum Zone {
		/** nothing decided yet, or no diffs */
		NONE,
		/** a part of the sample is not marked: whatever the labels so far say, it is not the answer */
		OPEN,
		/**
		 * the marks, if there was anything to mark, would pass it, but B alone lost trips, and no diff is of them: a person
		 * has to look
		 */
		LOST, PASS, GREY, FAIL
	}

	/** red: the share among the decided labels of it; contribution: to the red of the whole */
	public record ClassShare(String id, int diffs, int weight, double weightShare, int sampled, int green, int yellow,
	                         int red, Double redShare, Double contribution, double uncertainty) {
	}

	/**
	 * @param red         the share of RED among GREEN and RED by weight, null without any; low and high: 95% interval
	 * @param yellow      the share of YELLOW in the weight that has labels
	 * @param uncovered   the share of the weight no label stands for: not in red, the interval takes it for all GREEN
	 *                    and for all RED
	 * @param open        sampled and not marked yet: no PASS and no FAIL until then
	 * @param outside     marked but not in the sample: not counted
	 * @param unweighted  red when every diff counts one
	 * @param yellowHalf  red when a YELLOW is half a RED
	 * @param majorReds   ids of the T1 REDs a driver can not miss
	 */
	public record Result(Zone zone, Double red, Double low, Double high, String ratio, Double yellow, double uncovered,
	                     int diffs, int weight, int sampled, int labelled, int open, int outside, Double unweighted,
	                     Double yellowHalf, List<Long> majorReds, List<ClassShare> classes, List<String> explanation) {
	}

	private TurnLanesEstimate() {
	}

	// ---------------------------------------------------------------- sample

	/**
	 * Draws n more diffs, of the ones with no prob: PER_CLASS of every class, the rest one at a time to the class with
	 * the most weight x spread per diff it has already (Neyman, in whole diffs). Inside a class it is priority sampling
	 * (Duffield, Lund, Thorup, 2007): a diff has one random number for good, u in (0, 1], and the m with the largest
	 * size / u are drawn. With t the largest size / u left out, 1 / min(1, size / t) is an unbiased count of the diffs a
	 * drawn one stands for, however unequal the sizes are. More diffs are the next ones of the same order, so the prob
	 * is the one of a sample of that size drawn at once. The ones known before (1) stay out of it.
	 *
	 * @param seed the same one for every draw of an assessment
	 */
	static void draw(List<Diff> diffs, int n, long seed) {
		Map<String, List<Diff>> classes = byClass(diffs), could = new LinkedHashMap<>();
		Map<String, Integer> drawn = new HashMap<>();
		classes.forEach((c, all) -> {
			could.put(c, all.stream().filter(d -> !isKnown(d)).toList());
			drawn.put(c, (int) could.get(c).stream().filter(d -> d.prob != null).count());
		});
		int left = n;
		for (String c : could.keySet()) {
			int more = Math.min(left, Math.min(PER_CLASS, could.get(c).size()) - drawn.get(c));
			if (more > 0) {
				drawn.merge(c, more, Integer::sum);
				left -= more;
			}
		}
		for (; left > 0; left--) {
			String best = null;
			double bestScore = -1;
			for (Map.Entry<String, List<Diff>> e : could.entrySet()) {
				List<Diff> all = classes.get(e.getKey());
				int had = drawn.get(e.getKey());
				double score = weight(all) * spread(all) / (had + 1);
				if (had < e.getValue().size() && score > bestScore) {
					bestScore = score;
					best = e.getKey();
				}
			}
			if (best == null) {
				break;
			}
			drawn.merge(best, 1, Integer::sum);
		}
		could.forEach((c, all) -> {
			Map<Diff, Double> priority = new IdentityHashMap<>();
			all.forEach(d -> priority.put(d, size(d) / (1 - new SplittableRandom(31 * seed + d.stepId).nextDouble())));
			List<Diff> order = new ArrayList<>(all);
			order.sort(Comparator.comparingDouble((Diff d) -> priority.get(d)).reversed());
			int m = drawn.get(c);
			double t = m < order.size() ? priority.get(order.get(m)) : 0;
			for (int i = 0; i < order.size(); i++) {
				Diff d = order.get(i);
				d.prob = i < m ? Double.valueOf(Math.min(DRAWN, size(d) / t)) : null;
			}
		});
	}

	/** of a drawn diff that could not but be drawn; 1 is kept for the ones known before */
	private static final double DRAWN = Math.nextDown(1.0);

	private static boolean isKnown(Diff d) {
		return d.prob != null && d.prob == 1;
	}

	/** a diff no driver would notice still has a chance */
	private static double size(Diff d) {
		return d.weight * Math.max(d.dist, 1);
	}

	private static int weight(List<Diff> diffs) {
		return diffs.stream().mapToInt(d -> d.weight).sum();
	}

	/** of RED among the decided labels; the same for every class before any */
	private static double spread(List<Diff> diffs) {
		int g = count(diffs, Verdict.GREEN), r = count(diffs, Verdict.RED);
		double p = (r + 0.5) / (g + r + 1);
		return Math.sqrt(p * (1 - p));
	}

	private static int count(List<Diff> diffs, Verdict v) {
		return (int) diffs.stream().filter(d -> d.verdict == v).count();
	}

	private static Map<String, List<Diff>> byClass(List<Diff> diffs) {
		Map<String, List<Diff>> out = new LinkedHashMap<>();
		for (TurnLanesRules.Title c : TurnLanesRules.CLASSES) {
			out.put(c.id(), new ArrayList<>());
		}
		diffs.forEach(d -> out.computeIfAbsent(d.leaf, k -> new ArrayList<>()).add(d));
		out.values().removeIf(List::isEmpty);
		return out;
	}

	// ---------------------------------------------------------------- estimate

	/** @param lost the trips B alone failed on or drove another way */
	static Result of(List<Diff> diffs, int lost) {
		Map<String, List<Diff>> classes = byClass(diffs), labelled = new LinkedHashMap<>();
		int sampled = 0, marked = 0, outside = 0;
		for (Diff d : diffs) {
			sampled += d.prob != null ? 1 : 0;
			if (d.verdict != null && d.prob == null) {
				outside++;
			} else if (d.verdict != null) {
				marked++;
				labelled.computeIfAbsent(d.leaf, k -> new ArrayList<>()).add(d);
			}
		}
		Ratio point = ratio(diffs, true, false);
		int total = weight(diffs);
		List<ClassShare> shares = new ArrayList<>();
		for (Map.Entry<String, List<Diff>> e : classes.entrySet()) {
			List<Diff> all = e.getValue(), ls = labelled.getOrDefault(e.getKey(), List.of());
			Ratio own = ratio(all, true, false);
			int w = weight(all);
			shares.add(new ClassShare(e.getKey(), all.size(), w, (double) w / total,
					(int) all.stream().filter(d -> d.prob != null).count(), count(ls, Verdict.GREEN),
					count(ls, Verdict.YELLOW), count(ls, Verdict.RED), own.red,
					ls.isEmpty() || point.decided == 0 ? null : own.red == null ? 0 : own.red * own.decided / point.decided,
					w * spread(all)));
		}
		shares.sort(Comparator.comparingInt(ClassShare::weight).reversed());
		double[] interval = point.red == null ? null : interval(diffs, total == 0 ? 0 : point.uncovered / total);
		Zone zone = zone(point.red, interval, sampled - marked, lost);
		List<Long> major = labelled.values().stream().flatMap(List::stream)
				.filter(d -> d.verdict == Verdict.RED && d.type.equals("T1") && d.dist > MAJOR).map(d -> d.id).toList();
		Result r = new Result(zone, point.red, interval == null ? null : interval[0], interval == null ? null : interval[1],
				point.red == null ? null : String.format(Locale.ROOT, "%.1f : %.1f", 10 * (1 - point.red), 10 * point.red),
				point.yellow, total == 0 ? 0 : point.uncovered / total, diffs.size(), total, sampled, marked, sampled - marked,
				outside, ratio(diffs, false, false).red, ratio(diffs, true, true).red, major, shares,
				new ArrayList<>());
		explain(r, lost);
		return r;
	}

	/** a label, and the weight it stands for: its own one (d.weight, or 1) and a part of the diffs out of the sample */
	private record Counted(Diff d, double own, double others) {
	}

	/** @param uncovered the weight no label stands for */
	private record Ratio(Double red, Double yellow, double decided, double uncovered) {
	}

	/**
	 * The labels with the weight they stand for. The ones known before stand for themselves; the drawn ones of a class
	 * for all the others of it, each in proportion to the weight it adds to 1 / prob of its kind.
	 */
	private static List<Counted> counted(List<Diff> diffs, boolean weighted) {
		List<Counted> out = new ArrayList<>();
		for (List<Diff> all : byClass(diffs).values()) {
			List<Diff> drawn = new ArrayList<>();
			double rest = 0, stands = 0;
			for (Diff d : all) {
				double w = weighted ? d.weight : 1;
				if (d.prob == null || d.verdict == null) {
					rest += w;
				} else if (isKnown(d)) {
					out.add(new Counted(d, w, 0));
				} else {
					drawn.add(d);
					stands += w * (1 / d.prob - 1);
				}
			}
			for (Diff d : drawn) {
				double w = weighted ? d.weight : 1;
				out.add(new Counted(d, w, stands < 1e-9 ? rest / drawn.size() : rest * w * (1 / d.prob - 1) / stands));
			}
		}
		return out;
	}

	/** weight of RED over weight of GREEN and RED */
	private static Ratio ratio(List<Diff> diffs, boolean weighted, boolean yellowHalf) {
		double[] h = new double[Verdict.values().length];
		for (Counted c : counted(diffs, weighted)) {
			h[c.d.verdict.ordinal()] += c.own + c.others;
		}
		double g = h[Verdict.GREEN.ordinal()], y = h[Verdict.YELLOW.ordinal()], r = h[Verdict.RED.ordinal()];
		double decided = yellowHalf ? g + y + r : g + r, covered = g + y + r;
		double all = weighted ? weight(diffs) : diffs.size();
		return new Ratio(decided == 0 ? null : (yellowHalf ? r + y / 2 : r) / decided, covered == 0 ? null : y / covered,
				decided, Math.max(0, all - covered));
	}

	/**
	 * 95% interval of the share of RED. What a label says of its own diff is certain; what the labels say of the diffs
	 * out of the sample is Wilson's interval for as many labels as they are worth by the weight they stand for
	 * (Kish). So it does not shrink to a point when all the labels agree. The weight no label stands for may be all
	 * GREEN and may be all RED.
	 */
	private static double[] interval(List<Diff> diffs, double uncovered) {
		double own = 0, ownRed = 0, others = 0, othersRed = 0, squares = 0;
		for (Counted c : counted(diffs, true)) {
			if (c.d.verdict != Verdict.YELLOW) {
				own += c.own;
				others += c.others;
				squares += c.others * c.others;
				if (c.d.verdict == Verdict.RED) {
					ownRed += c.own;
					othersRed += c.others;
				}
			}
		}
		double low = 0, high = 0;
		if (others > 0) {
			double n = others * others / squares, p = othersRed / others, z = Z * Z / n;
			double mid = (p + z / 2) / (1 + z), half = Math.sqrt(z * (p * (1 - p) + z / 4)) / (1 + z);
			low = Math.max(0, mid - half);
			high = Math.min(1, mid + half);
		}
		double decided = own + others;
		return new double[] {(ownRed + others * low) / decided * (1 - uncovered),
				(ownRed + others * high) / decided * (1 - uncovered) + uncovered};
	}

	/**
	 * @param red      the share of RED, null when nothing is decided
	 * @param interval of it, not looked at while the sample is open
	 * @param open     how many of the sample are not marked
	 * @param lost     the trips B alone lost: without a diff too it is not "nothing has changed"
	 */
	static Zone zone(Double red, double[] interval, int open, int lost) {
		if (red == null) {
			return open == 0 && lost > 0 ? Zone.LOST : Zone.NONE;
		}
		if (open > 0) {
			return Zone.OPEN;
		}
		if (red <= PASS && interval[1] < FAIL) {
			return lost > 0 ? Zone.LOST : Zone.PASS;
		}
		return red >= FAIL && interval[0] > PASS ? Zone.FAIL : Zone.GREY;
	}

	private static void explain(Result r, int lost) {
		List<String> e = r.explanation;
		if (r.diffs == 0) {
			e.add("No diffs: the builds answer the same on every trip both drove the same way.");
			if (lost > 0) {
				e.add("B alone lost " + lost + " trips no diff is of: a person decides.");
			}
			return;
		}
		if (r.red == null) {
			e.add("Nothing decided yet: " + r.labelled + " of " + r.sampled + " sampled diffs are marked.");
			if (r.zone == Zone.LOST) {
				e.add("No GREEN and no RED, and B alone lost " + lost + " trips no diff is of: a person decides.");
			}
		} else {
			e.add(String.format(Locale.ROOT, "RED %.0f%% of decided [%.0f-%.0f%%], G : R = %s.", 100 * r.red, 100 * r.low,
					100 * r.high, r.ratio));
			e.add(switch (r.zone) {
				case OPEN -> "Not the answer yet: " + r.open + " of " + r.sampled + " sampled diffs are not marked.";
				case LOST -> "At most 10% RED, but B alone lost " + lost + " trips no diff is of: no PASS, a person decides.";
				case PASS -> "At most 10% RED, and below 20% with the whole interval: the fix passes.";
				case FAIL -> "At least 20% RED, and above 10% with the whole interval: the fix does not pass.";
				default -> (r.red <= PASS ? "At most 10% RED, but it may be 20% or more by the interval"
						: r.red >= FAIL ? "At least 20% RED, but it may be 10% or less by the interval" : "Between 10% and 20% RED")
						+ ": mark 10-20 more or discuss. Most uncertain: " + String.join("; ",
						r.classes.stream().sorted(Comparator.comparingDouble(ClassShare::uncertainty).reversed()).limit(2)
								.map(ClassShare::id).toList()) + ".";
			});
		}
		if (r.yellow != null && r.yellow > 0) {
			e.add(String.format(Locale.ROOT, "YELLOW %.0f%% of the marked weight, apart from the ratio.", 100 * r.yellow));
		}
		if (r.red != null && r.uncovered > 0) {
			e.add(String.format(Locale.ROOT, "No label stands for %.0f%% of the weight: the interval takes it for all GREEN and "
					+ "for all RED.", 100 * r.uncovered));
		}
		if (!r.majorReds.isEmpty()) {
			e.add(r.majorReds.size() + " major RED (T1, diversity above " + (int) MAJOR + "): a veto, if the criterion takes one.");
		}
		List<String> mixed = r.classes.stream().filter(c -> c.green > 0 && c.red > 0).map(ClassShare::id).toList();
		if (!mixed.isEmpty()) {
			e.add("Both GREEN and RED in: " + String.join("; ", mixed) + ".");
		}
		if (r.outside > 0) {
			e.add(r.outside + " labels outside the sample are not counted.");
		}
	}
}
