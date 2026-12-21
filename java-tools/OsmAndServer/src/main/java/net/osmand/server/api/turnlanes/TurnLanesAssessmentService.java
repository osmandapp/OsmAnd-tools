package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import org.springframework.stereotype.Service;

import com.fasterxml.jackson.annotation.JsonRawValue;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import net.osmand.server.api.turnlanes.TurnLanesCauses.Origin;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Assessment;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Change;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.DiffStep;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Known;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.LostTrip;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Traced;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Verdict;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Trip;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Check;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.ControlPair;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunStep;

/**
 * Stage 3 and 4: a fix A -> B, two runs of one dataset. Where they answer otherwise are its diffs. What is judged is a
 * trip passing a node: the right lanes depend on where it goes next. A diff stands for several trips only when they
 * can not be told apart there, see passage. A sample of the diffs is marked by people, {@link TurnLanesEstimate} tells
 * the share of RED from it, and a person decides.
 * <p>
 * A decided assessment, and one of an older version of the rules, is read-only.
 */
@Service
public class TurnLanesAssessmentService extends TurnLanesBaseService {

	/**
	 * Trips are the same at a node when they drive the same roads from BEHIND_M before it to AHEAD_M after it. The
	 * longest any build looks ahead from a node is 400 m, on a trunk and a motorway (determineTurnsToMerge).
	 */
	static final double BEHIND_M = 50, AHEAD_M = 400;

	private boolean stepsFilled;

	public static class AssessmentRequest {
		public long runA;
		public long runB;
	}

	public static class Decision {
		/** whether the fix goes in; null opens the assessment again */
		public Boolean approved;
		public String comment;
	}

	public static class Label {
		/** given by a person only, nothing is saved without it */
		public Verdict verdict;
		/** the right answer, "none" when there must be no instruction */
		public String expect;
		public String comment;
	}

	/** control: what the trips both runs drove on their own routes too say */
	public record View(Assessment assessment, boolean readOnly, TurnLanesEstimate.Result estimate, ControlPair control) {
	}

	/** an answer with its distance to the expected one */
	public record Answer(String text, RunStep result, TurnLanesDistance.Parts toExpected) {
	}

	/**
	 * All there is to mark a diff by, at one of its steps.
	 *
	 * @param byExpect  the verdict the expected answer gives
	 * @param stage     the first stage the traces of A and B differ after, null when they do not or there is none
	 * @param checksA   the collisions of A at the step, checksB of B, checksData of the data there: a warning, as
	 *                  "Looks like RED"
	 * @param explain   what the model of the collisions sees there, see TurnLanesCollisions.explain
	 */
	public record Card(Diff diff, boolean readOnly, Trip trip, Step step, Answer a, Answer b,
	                   TurnLanesDistance.Parts parts, TurnLanesDistance.Level level, Verdict byExpect, String stage,
	                   List<Check> checksA, List<Check> checksB, List<Check> checksData, @JsonRawValue String explain) {
	}

	/**
	 * Diffs that begin at one place, see TurnLanesCauses.
	 *
	 * @param stage  of S1-S6, the first one the builds part after at the source; 0 when the traces do not tell
	 * @param method of the stage; a and b: the instructions after it
	 * @param source the step on the trip with the most of its diffs
	 * @param rules  of the source on that trip
	 * @param diff   the diff of the source itself, null when the builds end with the same instruction there
	 * @param trips  the trips with any of its diffs
	 * @param length metres from the farthest of its diffs to the source
	 * @param diffs  from the source on, against the way the trips go
	 */
	public record Cause(int stage, String method, String a, String b, DiffStep source, long inWay, long outWay, String node,
	                    Map<String, Boolean> rules, Long diff, int trips, int length, List<Effect> diffs) {
	}

	/** a diff at one of its steps: the first stage the builds part after there, and the metres to the source */
	public record Effect(long diff, DiffStep at, int stage, int metres) {
	}

	// ---------------------------------------------------------------- assessment

	public List<Assessment> list() {
		fillSteps();
		List<Assessment> out = assessments.findAll();
		// the interval is not stored, and it matters only when the whole sample is marked
		out.forEach(s -> s.zone = (s.estimation == null || s.sampled > s.labelled
				? TurnLanesEstimate.zone(s.estimation, null, s.sampled - s.labelled, s.lostB) : estimate(s).zone()).name());
		return out;
	}

	private TurnLanesEstimate.Result estimate(Assessment s) {
		return TurnLanesEstimate.of(assessments.findDiffs(s), s.lostB);
	}

	/** of two runs of one dataset; the one there is when the pair was assessed under these rules already */
	public synchronized View create(long runA, long runB) {
		check(runA != runB, "A and B are the same run");
		Run a = getRun(runA), b = getRun(runB);
		check(a.datasetId == b.datasetId, "A and B are runs of different datasets");
		checkState(a.status == Status.DONE, "Run A is " + a.status + ", not DONE");
		checkState(b.status == Status.DONE, "Run B is " + b.status + ", not DONE");
		if (assessments.find(runA, runB, TurnLanesRules.VERSION).isEmpty()) {
			Assessment s = new Assessment();
			s.runA = runA;
			s.runB = runB;
			s.rulesVer = TurnLanesRules.VERSION;
			s.created = System.currentTimeMillis();
			List<Diff> diffs = diffs(a, b);
			assessments.count(s);
			tx.executeWithoutResult(t -> {
				assessments.insert(s);
				assessments.insertDiffs(diffs);
				assessments.countChanged(s);
			});
		}
		return open(runA, runB, TurnLanesRules.VERSION);
	}

	/** under the newest rules the pair has when the version is null; the estimate is counted again every time */
	public synchronized View open(long runA, long runB, Integer rulesVer) {
		Assessment s = get(runA, runB, rulesVer);
		TurnLanesEstimate.Result estimate = estimate(s);
		if (!isReadOnly(s) && !Objects.equals(estimate.red(), s.estimation)) {
			assessments.setEstimation(s, estimate.red());
			s.estimation = estimate.red();
		}
		s.zone = estimate.zone().name();
		return new View(s, isReadOnly(s), estimate, runs.findControls(runA, runB));
	}

	/** n more diffs to mark: what the grey zone asks for */
	public synchronized View extend(long runA, long runB, int n) {
		Assessment s = writable(get(runA, runB, null));
		List<Diff> diffs = assessments.findDiffs(s);
		TurnLanesEstimate.draw(diffs, Math.max(1, Math.min(n, 100)), seed(getRun(runA), getRun(runB)));
		tx.executeWithoutResult(t -> assessments.setProbs(diffs));
		return open(runA, runB, s.rulesVer);
	}

	/**
	 * A fix goes in by the whole sample only: a part of it is the order it was marked in. It can be turned down at any
	 * time, one look may be enough for that.
	 */
	public synchronized View decide(long runA, long runB, Decision decision, String author) {
		Assessment s = get(runA, runB, null);
		checkState(s.rulesVer == TurnLanesRules.VERSION, "The assessment is of the rules " + s.rulesVer
				+ ", the rules now are " + TurnLanesRules.VERSION + ": assess the pair again");
		check(decision.approved == null || !text(decision.comment).isEmpty(), "A decision needs a comment");
		int open = open(runA, runB, s.rulesVer).estimate().open(); // counts the estimate it is decided by
		checkState(!Boolean.TRUE.equals(decision.approved) || open == 0, "Not approved: " + open
				+ " of the sample are not marked yet");
		s.approved = decision.approved;
		s.comment = text(decision.comment).isEmpty() ? null : text(decision.comment);
		s.author = author;
		s.updated = System.currentTimeMillis();
		assessments.setDecision(s);
		return open(runA, runB, s.rulesVer);
	}

	/**
	 * With its diffs and everything people marked on them. A decision under the old rules can not be taken off, so such
	 * an assessment goes with it: else it would hold its runs for good.
	 */
	public synchronized void delete(long runA, long runB, Integer rulesVer) {
		Assessment s = get(runA, runB, rulesVer);
		checkState(s.approved == null || s.rulesVer != TurnLanesRules.VERSION, "The assessment is decided: open it again first");
		tx.executeWithoutResult(t -> assessments.delete(s));
	}

	private Assessment get(long runA, long runB, Integer rulesVer) {
		fillSteps();
		return found(rulesVer == null ? assessments.findLast(runA, runB) : assessments.find(runA, runB, rulesVer),
				"assessment", runA + " -> " + runB);
	}

	/**
	 * A file of revision 4 has no diff_step, see TurnLanesRepositoryConfiguration. The runs of an assessment do not
	 * change, so its trips are found again, once. Labels and weights stay as they are. Of diffs that differ by the right
	 * answer only, the one of the most trips gets the trips nobody can tell whose they were.
	 */
	private synchronized void fillSteps() {
		if (stepsFilled) {
			return;
		}
		for (Assessment s : assessments.findWithoutSteps()) {
			List<Diff> diffs = assessments.findDiffs(s);
			Map<Long, Diff> byStep = new HashMap<>();
			for (Diff d : diffs) {
				d.steps = new ArrayList<>(List.of(new DiffStep(d.stepId, d.tripNum, d.stepNum)));
				byStep.put(d.stepId, d);
			}
			for (Group g : groups(getRun(s.runA), getRun(s.runB), Map.of(), Map.of())) {
				g.steps.stream().map(x -> byStep.get(x.stepId())).filter(Objects::nonNull)
						.max(Comparator.comparingInt(d -> d.weight)).ifPresent(d -> g.steps.stream()
								.filter(x -> !byStep.containsKey(x.stepId())).forEach(d.steps::add));
			}
			tx.executeWithoutResult(t -> {
				assessments.insertSteps(diffs);
				assessments.countChanged(s);
			});
		}
		stepsFilled = true;
	}

	private static boolean isReadOnly(Assessment s) {
		return s.approved != null || s.rulesVer != TurnLanesRules.VERSION;
	}

	private static Assessment writable(Assessment s) {
		checkState(s.approved == null, "The assessment is decided, it is read-only");
		checkState(!isReadOnly(s), "The assessment is of the old rules " + s.rulesVer + ", it is read-only");
		return s;
	}

	// ---------------------------------------------------------------- diffs

	/** a diff below it is not one to a driver: another order of the arrows of a lane not to take is 0.2 */
	static final double INVISIBLE = 1;

	/** trips that are the same at a node and get the same two answers there, shown by one of them */
	private static class Group {
		private Change change;
		/** what the diff of these runs under the rules before was, and what any diff of the step was marked with */
		private Diff before;
		private Known known;
		private Map<String, Boolean> rules;
		private final List<DiffStep> steps = new ArrayList<>();

		/** the one with more known about it is shown */
		boolean isBetter(Diff d, Known k) {
			return change == null || before == null && d != null || before != null && !isGiven(before) && d != null
					&& isGiven(d) || before == null && known == null && k != null;
		}
	}

	/** by a person, for these two answers */
	private static boolean isGiven(Diff d) {
		return d.verdict != null && !d.carried;
	}

	/**
	 * The new diffs of a pair with the sample drawn, and what is known about them from earlier fixes and rules. The right
	 * answer of a place is known from any fix; the verdict is of these two answers, so a person gives it for each pair.
	 */
	private List<Diff> diffs(Run a, Run b) {
		Map<Long, Known> known = new HashMap<>();
		assessments.findKnown(a.datasetId).forEach(k -> known.put(k.stepId(), k)); // the latest is the last
		Map<Long, Diff> before = new HashMap<>();
		assessments.findLast(a.id, b.id).ifPresent(s -> assessments.findDiffs(s).forEach(d -> before.put(d.stepId, d)));
		List<Diff> diffs = new ArrayList<>();
		for (Group g : groups(a, b, known, before)) {
			Diff d = diff(a, b, g);
			if (d.dist < INVISIBLE) {
				continue;
			}
			d.rules = GSON.toJson(g.rules);
			d.leaf = TurnLanesRules.classOf(TurnLanesRules.DiffType.valueOf(d.type),
					TurnLanesRules.change(d.turnA, d.lanesA, d.turnB, d.lanesB), g.rules);
			Diff old = g.before;
			if (old != null && (isGiven(old) || g.known == null)) {
				d.prob = old.prob != null && old.prob == 1 ? old.prob : null;
				d.comment = old.comment;
				d.author = old.author;
				d.updated = old.updated;
				expect(d, old.expect);
				d.verdict = isGiven(old) ? old.verdict : null;
			} else if (g.known != null) {
				// the right answer is there already, so it is in without being drawn
				d.prob = 1.0;
				d.comment = g.known.comment();
				d.author = g.known.author();
				d.updated = g.known.updated();
				expect(d, g.known.expect());
				d.carried = true;
			}
			diffs.add(d);
		}
		// under new rules the classes are other ones, so it is drawn again; most of it is the same, see draw
		int sampled = (int) before.values().stream().filter(d -> d.prob != null && d.prob < 1).count();
		TurnLanesEstimate.draw(diffs, Math.max(TurnLanesEstimate.SAMPLE, sampled), seed(a, b));
		return diffs;
	}

	private static long seed(Run a, Run b) {
		return a.created + b.created;
	}

	private List<Group> groups(Run a, Run b, Map<Long, Known> known, Map<Long, Diff> before) {
		// by what the trips have in common, then by the right answer, "" when it is not known
		Map<String, Map<String, Group>> groups = new LinkedHashMap<>();
		List<Step> steps = List.of();
		List<JsonObject> contexts = List.of();
		boolean leftSide = false;
		int trip = 0;
		for (Change c : assessments.findChanges(a.id, b.id)) {
			if (c.tripNum() != trip) {
				trip = c.tripNum();
				steps = datasets.findSteps(a.datasetId, trip);
				contexts = contexts(steps);
				leftSide = found(datasets.findTrip(a.datasetId, trip), "trip", trip).leftSide();
			}
			int i = 0;
			while (steps.get(i).id() != c.stepId()) {
				i++;
			}
			Known k = known.get(c.stepId());
			Diff d = before.get(c.stepId());
			Group g = groups.computeIfAbsent(answerA(c) + " -> " + answerB(c) + " " + passage(steps, contexts, i),
					x -> new LinkedHashMap<>()).computeIfAbsent(k == null ? "" : k.expect(), x -> new Group());
			g.steps.add(new DiffStep(c.stepId(), trip, steps.get(i).num()));
			if (g.isBetter(d, k)) {
				g.change = c;
				g.before = d;
				g.known = k;
				g.rules = TurnLanesRules.rules(contexts, i, leftSide);
			}
		}
		List<Group> out = new ArrayList<>();
		for (Map<String, Group> same : groups.values()) {
			// one right answer is the one of all of them; two of them, and nobody knows which the others have
			Group unknown = same.size() == 2 ? same.remove("") : null;
			if (unknown != null) {
				same.values().iterator().next().steps.addAll(unknown.steps);
			}
			out.addAll(same.values());
		}
		return out;
	}

	/** the node a step is at, and the roads its trip takes to it and after it */
	static String passage(List<Step> trip, List<JsonObject> contexts, int i) {
		StringBuilder s = new StringBuilder(trip.get(i).node());
		double d = 0;
		for (int k = i - 1; k >= 0 && (d += contexts.get(k).get("length").getAsDouble()) <= BEHIND_M; k--) {
			move(s, trip.get(k));
		}
		s.append(" < ").append(trip.get(i).inWay()).append(" > ").append(trip.get(i).outWay());
		d = 0;
		for (int k = i + 1; k < trip.size() && (d += contexts.get(k - 1).get("length").getAsDouble()) <= AHEAD_M; k++) {
			move(s, trip.get(k));
		}
		return s.toString();
	}

	private static void move(StringBuilder s, Step step) {
		if (step.inWay() != step.outWay()) {
			s.append(' ').append(step.inWay()).append('>').append(step.outWay()).append('@').append(step.node());
		}
	}

	private static Diff diff(Run a, Run b, Group g) {
		Change c = g.change;
		Diff d = new Diff();
		d.runA = a.id;
		d.runB = b.id;
		d.rulesVer = TurnLanesRules.VERSION;
		d.stepId = c.stepId();
		d.turnA = c.turnA();
		d.lanesA = c.lanesA();
		d.muteA = c.muteA();
		d.turnB = c.turnB();
		d.lanesB = c.lanesB();
		d.muteB = c.muteB();
		d.steps = g.steps;
		d.weight = (int) g.steps.stream().mapToInt(DiffStep::trip).distinct().count();
		d.dist = TurnLanesDistance.driver(answerA(c), answerB(c));
		d.type = TurnLanesRules.diffType(d.turnA, d.lanesA, d.muteA, d.turnB, d.lanesB, d.muteB).name();
		return d;
	}

	private static String answerA(Change c) {
		return instruction(c.turnA(), c.lanesA(), c.muteA());
	}

	private static String answerB(Change c) {
		return instruction(c.turnB(), c.lanesB(), c.muteB());
	}

	private static String answerA(Diff d) {
		return instruction(d.turnA, d.lanesA, d.muteA);
	}

	private static String answerB(Diff d) {
		return instruction(d.turnB, d.lanesB, d.muteB);
	}

	/** the sample first, in it the ones that look like RED, then by weight: what there is to mark is on the top */
	public List<Diff> diffs(long runA, long runB, Integer rulesVer) {
		Assessment s = get(runA, runB, rulesVer);
		List<Diff> diffs = new ArrayList<>(assessments.findDiffs(s));
		assessments.loadSteps(s, diffs);
		assessments.loadCollisions(s, diffs);
		diffs.forEach(d -> d.suspect = TurnLanesSuspect.of(d));
		diffs.sort(Comparator.comparing((Diff d) -> d.prob == null).thenComparing(d -> d.suspect.isEmpty())
				.thenComparing(d -> -d.weight * d.dist));
		return diffs;
	}

	/** a pair is grouped in seconds, and neither its runs nor its diffs change: the last ones are kept */
	private final Map<String, List<Cause>> causes = new LinkedHashMap<>(8, 0.75f, true) {
		@Override
		protected boolean removeEldestEntry(Map.Entry<String, List<Cause>> eldest) {
			return size() > 4;
		}
	};

	/** the diffs of a pair by where they begin, every diff in one cause; the ones with the most diffs first */
	public List<Cause> causes(long runA, long runB, Integer rulesVer) {
		Assessment s = get(runA, runB, rulesVer);
		synchronized (causes) {
			return causes.computeIfAbsent(s.runA + " " + s.runB + " " + s.rulesVer + " " + s.created, k -> findCauses(s));
		}
	}

	/** a trip with what its steps are like, read once for all the causes on it */
	private record Route(List<Step> steps, List<JsonObject> contexts, boolean leftSide) {

		/** from a step to a later one */
		int metres(int from, int to) {
			return (int) Math.round(contexts.subList(from - 1, to - 1).stream().mapToDouble(c -> c.get("length").getAsDouble()).sum());
		}
	}

	private Route route(Assessment s, int trip) {
		List<Step> steps = datasets.findSteps(s.datasetId, trip);
		return new Route(steps, contexts(steps), found(datasets.findTrip(s.datasetId, trip), "trip", trip).leftSide());
	}

	private List<Cause> findCauses(Assessment s) {
		List<Diff> diffs = assessments.findDiffs(s);
		assessments.loadSteps(s, diffs);
		Map<Long, Origin> origins = new HashMap<>();
		Map<Integer, List<Traced>> traced = new LinkedHashMap<>();
		assessments.findTraced(s).forEach(t -> traced.computeIfAbsent(t.trip(), k -> new ArrayList<>()).add(t));
		traced.values().forEach(t -> origins.putAll(TurnLanesCauses.origins(t)));
		Map<String, Map<Diff, List<DiffStep>>> byKey = new LinkedHashMap<>();
		for (Diff d : diffs) {
			// the trips of a diff are the same for 400 m on, but a chain may be longer: the most of them decide
			Map<String, List<DiffStep>> parts = new LinkedHashMap<>();
			for (DiffStep x : d.steps) {
				Origin o = origins.get(x.stepId());
				parts.computeIfAbsent(o == null ? "diff " + d.id : o.source().key(), k -> new ArrayList<>()).add(x);
			}
			String key = parts.entrySet().stream().max(Comparator.comparingInt(e -> e.getValue().size())).orElseThrow().getKey();
			byKey.computeIfAbsent(key, k -> new LinkedHashMap<>()).put(d, parts.get(key));
		}
		Map<Integer, Route> trips = new HashMap<>();
		List<Cause> out = new ArrayList<>();
		byKey.values().forEach(steps -> out.add(cause(s, steps, origins, trips)));
		out.sort(Comparator.comparingInt(c -> -c.diffs().size()));
		return out;
	}

	/** steps: of each diff, the ones that begin at the source; trips: the ones read so far */
	private Cause cause(Assessment s, Map<Diff, List<DiffStep>> steps, Map<Long, Origin> origins, Map<Integer, Route> trips) {
		Map<Integer, Integer> perTrip = new TreeMap<>();
		steps.values().forEach(x -> x.stream().map(DiffStep::trip).distinct().forEach(t -> perTrip.merge(t, 1, Integer::sum)));
		int shown = perTrip.entrySet().stream().max(Map.Entry.<Integer, Integer>comparingByValue()
				.thenComparing(Map.Entry.comparingByKey(Comparator.reverseOrder()))).orElseThrow().getKey();
		List<Effect> effects = new ArrayList<>();
		steps.forEach((d, all) -> {
			DiffStep at = all.stream().filter(x -> x.trip() == shown).findFirst().orElse(all.get(0));
			Origin o = origins.get(at.stepId());
			effects.add(new Effect(d.id, at, o == null ? 0 : o.stage() + 1, o == null ? 0
					: trips.computeIfAbsent(at.trip(), t -> route(s, t)).metres(at.step(), o.source().at().num())));
		});
		effects.sort(Comparator.comparingInt(Effect::metres).thenComparing(x -> x.at().trip()));
		DiffStep any = effects.stream().map(Effect::at).filter(x -> x.trip() == shown).findFirst().orElseThrow();
		Origin origin = origins.get(any.stepId());
		int num = origin == null ? any.step() : origin.source().at().num();
		Route trip = trips.computeIfAbsent(shown, t -> route(s, t));
		Step source = trip.steps().get(num - 1);
		Long own = steps.keySet().stream().filter(d -> d.steps.stream().anyMatch(x -> x.stepId() == source.id())).map(d -> d.id)
				.findFirst().orElse(null);
		return new Cause(origin == null ? 0 : origin.source().stage() + 1,
				origin == null ? null : TurnLanesRunner.STAGES[origin.source().stage()],
				origin == null ? "" : origin.source().a(), origin == null ? "" : origin.source().b(),
				new DiffStep(source.id(), shown, num), source.inWay(), source.outWay(), source.node(),
				TurnLanesRules.rules(trip.contexts(), num - 1, trip.leftSide()), own, perTrip.size(),
				effects.get(effects.size() - 1).metres(), effects);
	}

	/** the trips one of the builds failed on or drove another way: no diff is of them */
	public List<LostTrip> lost(long runA, long runB) {
		get(runA, runB, null);
		return assessments.findLost(runA, runB);
	}

	/** @param stepId the one of its steps to show it at, null for the one it is classed by */
	public Card card(long diffId, Long stepId) {
		Diff d = found(assessments.findDiff(diffId), "diff", diffId);
		Assessment s = get(d.runA, d.runB, d.rulesVer);
		d.steps = assessments.findSteps(diffId);
		long at = stepId == null ? d.stepId : stepId;
		check(d.steps.stream().anyMatch(x -> x.stepId() == at), "The diff " + diffId + " is not at the step " + at);
		Step step = found(datasets.findStep(at), "step", at);
		RunStep a = found(runs.findStep(d.runA, at), "result", at);
		RunStep b = found(runs.findStep(d.runB, at), "result", at);
		d.suspect = TurnLanesSuspect.of(d);
		String ta = answerA(d), tb = answerB(d);
		Trip trip = found(datasets.findTrip(s.datasetId, step.tripNum()), "trip", step.tripNum());
		JsonObject explain = TurnLanesCollisions.explain(contexts(datasets.findSteps(s.datasetId, step.tripNum())),
				step.num() - 1, trip.leftSide());
		return new Card(d, isReadOnly(s), trip, step,
				new Answer(ta, a, d.expect == null ? null : TurnLanesDistance.parts(d.expect, ta)),
				new Answer(tb, b, d.expect == null ? null : TurnLanesDistance.parts(d.expect, tb)),
				TurnLanesDistance.parts(ta, tb), TurnLanesDistance.level(d.dist), byExpect(d), firstDiffering(a, b),
				runs.findChecks(d.runA, at), runs.findChecks(d.runB, at), runs.findDatasetChecks(at),
				explain == null ? null : GSON.toJson(explain));
	}

	/** of the whole diff, at whatever step it is shown: nothing is saved without the verdict a person has chosen */
	public synchronized Card label(long diffId, Long stepId, Label label, String author) {
		Diff d = found(assessments.findDiff(diffId), "diff", diffId);
		writable(get(d.runA, d.runB, d.rulesVer));
		String expect = text(label.expect);
		check(expect.isEmpty() || TurnLanesDistance.isAnswer(expect),
				"Not an instruction: " + expect + "; e.g. [MUTE] TL:+TL|C,TR or none");
		String comment = text(label.comment);
		check(label.verdict != null, "No verdict: RED, YELLOW or GREEN is needed");
		expect(d, expect.isEmpty() ? null : expect);
		d.verdict = label.verdict;
		d.carried = false;
		d.comment = comment.isEmpty() ? null : comment;
		d.author = author;
		d.updated = System.currentTimeMillis();
		assessments.setLabel(d);
		open(d.runA, d.runB, d.rulesVer); // the list shows the estimate
		return card(diffId, stepId);
	}

	private static void expect(Diff d, String expect) {
		d.expect = expect;
		d.distA = expect == null ? null : TurnLanesDistance.driver(expect, answerA(d));
		d.distB = expect == null ? null : TurnLanesDistance.driver(expect, answerB(d));
	}

	private static Verdict byExpect(Diff d) {
		if (d.expect == null) {
			return null;
		}
		return switch (TurnLanesDistance.closer(d.expect, answerA(d), answerB(d))) {
			case BETTER -> Verdict.GREEN;
			case SAME -> Verdict.YELLOW;
			case WORSE -> Verdict.RED;
		};
	}

	/** a build that gave no trace there said nothing at any stage */
	private static String firstDiffering(RunStep a, RunStep b) {
		Map<String, String> sa = stages(a), sb = stages(b);
		if (sa.isEmpty() && sb.isEmpty()) {
			return null;
		}
		for (String stage : TurnLanesRunner.STAGES) {
			if (!sa.getOrDefault(stage, "").equals(sb.getOrDefault(stage, ""))) {
				return stage;
			}
		}
		return null;
	}

	private static Map<String, String> stages(RunStep r) {
		Map<String, String> out = new LinkedHashMap<>();
		if (r.trace() != null) {
			GSON.fromJson(r.trace(), JsonObject.class).getAsJsonArray("stages").forEach(e -> {
				JsonArray stage = e.getAsJsonArray();
				out.put(stage.get(0).getAsString(), stage.get(1).getAsString());
			});
		}
		return out;
	}
}
