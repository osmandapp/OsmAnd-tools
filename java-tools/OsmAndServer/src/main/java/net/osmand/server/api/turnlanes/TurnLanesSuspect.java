package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import net.osmand.server.api.turnlanes.TurnLanesRules.Title;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;

/**
 * What in the answer of B looks like RED before anyone marked it, where the answer of A did not have it. A hint for the
 * person who marks: no rule R, no part of a class, and never a verdict. That B has it and A had it too says nothing:
 * many right answers are like that, e.g. KL:+C|C,TSLR.
 */
public final class TurnLanesSuspect {

	private static final String NO_ACTIVE = "NO_ACTIVE", OTHER_ARROW = "OTHER_ARROW";

	public static final List<Title> CHECKS = List.of(
			new Title(NO_ACTIVE, "B shows lanes and none of them is active"),
			new Title(OTHER_ARROW, "No active lane of B has the arrow of its manoeuvre"));

	/** lanes of a slight bend are the ones straight on */
	private static final Set<String> STRAIGHT = Set.of("C", "KL", "KR", "TSLL", "TSLR");

	private TurnLanesSuspect() {
	}

	/** the ids of the checks that tell of it */
	static List<String> of(Diff d) {
		List<String> out = new ArrayList<>();
		if (noActive(d.lanesB) && !noActive(d.lanesA)) {
			out.add(NO_ACTIVE);
		}
		if (otherArrow(d.turnB, d.lanesB) && !otherArrow(d.turnA, d.lanesA)) {
			out.add(OTHER_ARROW);
		}
		return out;
	}

	private static boolean noActive(String lanes) {
		return lanes != null && !lanes.isEmpty() && active(lanes).isEmpty();
	}

	private static boolean otherArrow(String turn, String lanes) {
		// the exit of a roundabout has no arrow of its own
		if (turn == null || turn.startsWith("RN") || lanes == null) {
			return false;
		}
		List<String> active = active(lanes);
		return !active.isEmpty() && !active.contains(turn) && !(turn.equals("C") && active.stream().anyMatch(STRAIGHT::contains));
	}

	/** the arrow to take in every active lane, the first one of it */
	private static List<String> active(String lanes) {
		return Arrays.stream(lanes.split("\\|")).filter(l -> l.startsWith("+")).map(l -> l.substring(1).split(",")[0])
				.toList();
	}
}
