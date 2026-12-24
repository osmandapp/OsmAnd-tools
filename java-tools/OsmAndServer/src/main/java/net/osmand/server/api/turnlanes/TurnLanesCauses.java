package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Traced;
import net.osmand.util.MapUtils;

/**
 * Where the change of an instruction begins. The second stage, determineTurnsToMerge, goes from the end of a route to its
 * start and fits the active lanes of an instruction to the next one, so a change at one node changes the ones before it.
 * The trace of the two builds tells it: an instruction that is another one after the first stage is a source itself, one
 * that is the same there and another one after the second stage follows the next instruction with lanes.
 * <p>
 * It is a guess by the traces, not a proof: only a build with the fix switched off at the source is one.
 */
class TurnLanesCauses {

	private static final int CREATE = 0, MERGE = 1;
	/** the longest any build merges over, on a trunk and a motorway */
	private static final double MERGE_M = 400;
	/** of a build without a trace there: it gave no instruction at any stage */
	private static final String[] SILENT = new String[TurnLanesRunner.STAGES.length];

	static {
		Arrays.fill(SILENT, "");
	}

	/** the stage of a source is the first one the builds part after, -1 when the traces do not tell; a, b: after it */
	record Source(Traced at, int stage, String a, String b) {

		/** the same on every trip that comes there */
		String key() {
			return stage + " " + at.inWay() + " " + at.outWay() + " " + at.node() + " " + a + " -> " + b;
		}
	}

	/** what a changed step comes from, and the first stage it is another one after itself */
	record Origin(Source source, int stage) {
	}

	private static class Node {
		private final Traced step;
		private final String[] a;
		private final String[] b;
		private final int stage;
		private Source source;

		Node(Traced step) {
			this.step = step;
			a = stages(step.traceA());
			b = stages(step.traceB());
			int s = 0;
			while (s < a.length && a[s].equals(b[s])) {
				s++;
			}
			stage = s == a.length ? -1 : s;
		}

		boolean hasLanes() {
			return a[CREATE].contains(":") || b[CREATE].contains(":");
		}

		/** a turn without lanes: nothing before it is fitted to what is after it */
		boolean isBarrier() {
			return isTurnWithoutLanes(a[CREATE]) && isTurnWithoutLanes(b[CREATE]);
		}
	}

	private static boolean isTurnWithoutLanes(String answer) {
		return !answer.isEmpty() && !answer.contains(":")
				&& !List.of("C", "KL", "KR", "TSLL", "TSLR").contains(answer.replace("[MUTE] ", ""));
	}

	/**
	 * @param trip the traced steps of one trip, in its order
	 * @return by the step id, of the steps the traces of the builds differ at
	 */
	static Map<Long, Origin> origins(List<Traced> trip) {
		List<Node> nodes = new ArrayList<>();
		for (Traced t : trip) {
			nodes.add(new Node(t));
		}
		Map<Long, Origin> out = new HashMap<>();
		Node next = null; // the next one with lanes, null when there is none to fit to
		for (int i = nodes.size() - 1; i >= 0; i--) {
			Node n = nodes.get(i);
			if (n.stage >= 0) {
				boolean follows = n.stage == MERGE && next != null && (next.stage == CREATE || next.stage == MERGE)
						&& distance(n.step, next.step) <= MERGE_M;
				n.source = follows ? next.source : new Source(n.step, n.stage, n.a[n.stage], n.b[n.stage]);
				out.put(n.step.stepId(), new Origin(n.source, n.stage));
			}
			if (n.hasLanes()) {
				next = n;
			} else if (n.isBarrier()) {
				next = null;
			}
		}
		return out;
	}

	/** as the crow flies: what is farther than that is farther by road too */
	private static double distance(Traced from, Traced to) {
		return metres(from.node(), to.node());
	}

	/** between two nodes, "lat, lon" each */
	static double metres(String from, String to) {
		String[] p = from.split(","), q = to.split(",");
		return MapUtils.getDistance(Double.parseDouble(p[0].trim()), Double.parseDouble(p[1].trim()),
				Double.parseDouble(q[0].trim()), Double.parseDouble(q[1].trim()));
	}

	/** the instruction after each of TurnLanesRunner.STAGES */
	private static String[] stages(String trace) {
		if (trace == null) {
			return SILENT;
		}
		String[] out = SILENT.clone();
		List<String> names = List.of(TurnLanesRunner.STAGES);
		for (JsonElement e : TurnLanesBaseService.GSON.fromJson(trace, JsonObject.class).getAsJsonArray("stages")) {
			JsonArray stage = e.getAsJsonArray();
			int s = names.indexOf(stage.get(0).getAsString());
			if (s >= 0) {
				out[s] = stage.get(1).getAsString();
			}
		}
		return out;
	}
}
