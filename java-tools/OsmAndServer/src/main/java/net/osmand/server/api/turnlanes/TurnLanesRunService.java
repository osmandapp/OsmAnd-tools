package net.osmand.server.api.turnlanes;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.annotation.JsonRawValue;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.server.api.turnlanes.TurnLanesCollisions.Collision;
import net.osmand.server.api.turnlanes.TurnLanesGenService.ChangedMap;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Dataset;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Trip;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Check;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckCount;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckGroup;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckRows;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckTrip;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Control;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run.Source;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunStep;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunTrip;
import net.osmand.tester.GenerateTurnLanesTest;

/**
 * Stage 2: every trip of a dataset driven by one build, and what it says at each step. The build is this server's own
 * code, a night build or a local one, see {@link TurnLanesBuilds} and {@link TurnLanesRunner}. A run knows nothing of
 * the rules: the results are compared in {@link TurnLanesAssessmentService}.
 */
@Service
public class TurnLanesRunService extends TurnLanesBaseService {

	private static final int PAGE = 200;
	/** how long a build may take to end after its last trip */
	private static final int EXIT_S = 20;
	/** a build given the routes searches every such trip itself too, the first one included: 2% of them */
	static final int CONTROL_EVERY = 50;
	private static final String OWN_ROUTES_HINT = ". Delete this run and start it with \"Build finds its own routes\" on";

	@Autowired
	private TurnLanesBuilds builds;

	@Autowired
	TurnLanesGenService gen;

	public static class RunRequest {
		public long datasetId;
		public Source source;
		/** the name of the build for night and local; for server its own branch when empty */
		public String branch;
		/** for server its own commit when null */
		public String commit;
		/** the build searches the routes itself, for a fix that changes the routing; else it is given the dataset's */
		public boolean ownRoutes;
		/** the maps have changed: on a new version of the dataset, made first */
		public boolean newMaps;
	}

	/** what a run said at a step, null where the run did not come to it */
	public record StepResult(Step step, RunStep result) {
	}

	/** control: null when the trip was not driven on the build's own route too */
	public record TripResults(Trip trip, List<StepResult> steps, Control control) {
	}

	// ---------------------------------------------------------------- run

	/** driven at once, after the jobs queued before it: the one that makes the version of its dataset may be among them */
	public synchronized Run create(RunRequest req) throws IOException {
		Dataset d = getDataset(req.datasetId);
		boolean version = d.versionOf != null && (d.status == Status.QUEUED || d.status == Status.RUNNING);
		checkState(d.status == Status.DONE || version, "Dataset " + d.name + " is " + d.status + ", not DONE");
		check(req.source != null, "Source: server, night or local");
		check(req.ownRoutes || d.routes || version || req.newMaps, "Dataset " + d.name + " has no routes in it: the build has to find its own");
		Run r = new Run();
		r.source = req.source;
		r.ownRoutes = req.ownRoutes;
		if (r.source == Source.server) {
			String[] own = serverBuild();
			r.branch = text(req.branch).isEmpty() ? own[0] : text(req.branch);
			r.commit = req.commit == null ? own[1] : text(req.commit);
			check(!r.branch.isEmpty(), "Branch is not set");
		} else {
			r.branch = builds.normalize(req.branch, r.source == Source.local);
			r.commit = text(req.commit);
		}
		r.created = System.currentTimeMillis();
		r.status = Status.QUEUED;
		// the last of what can be refused
		r.datasetId = req.newMaps ? gen.createVersion(d.id).id : d.id;
		Run same = runs.find(r.datasetId, r.branch, r.commit).orElse(null);
		if (same == null) {
			runs.insert(r);
		} else {
			String name = "Run " + same.id + " of " + r.branch + (r.commit.isEmpty() ? "" : " " + r.commit);
			checkState(!isActive(same.id), name + " is " + same.status);
			checkState(same.assessments == 0, name + " is there and has an assessment: give another commit");
			checkState(!runs.hasSteps(same.id), name + " is there with its results: delete it or give another commit");
			r.id = same.id;
			runs.restart(r.id, r.source, r.ownRoutes, r.created);
		}
		submit(r.id, runs::setStatus, job -> drive(getDataset(r.datasetId), r, job));
		return getRun(r.id);
	}

	/** of a dataset, of all of them when null */
	public List<Run> list(Long datasetId) {
		List<Run> out = datasetId == null ? runs.findAll() : runs.findByDataset(datasetId);
		out.forEach(r -> r.phase = phase(r.id));
		return out;
	}

	public void delete(long id) {
		Run r = getRun(id);
		checkState(!isActive(id), "Run " + id + " is " + r.status + ": cancel it first");
		checkState(r.assessments == 0, "Run " + id + " has assessments (" + r.assessments + "): delete them first");
		runs.delete(id);
	}

	/** rerouted: only the ones it drove otherwise; ownDiffers: only the ones its own route is another on */
	public List<RunTrip> trips(long runId, boolean rerouted, boolean ownDiffers, String sort, boolean desc, int offset, int limit) {
		getRun(runId);
		return runs.findTrips(runId, rerouted, ownDiffers, sort, desc, offset, limit);
	}

	public TripResults trip(long runId, int num) {
		Run r = getRun(runId);
		Map<Long, RunStep> results = new HashMap<>();
		runs.findSteps(runId, num).forEach(x -> results.put(x.stepId(), x));
		return new TripResults(found(datasets.findTrip(r.datasetId, num), "trip", num),
				datasets.findSteps(r.datasetId, num).stream().map(s -> new StepResult(s, results.get(s.id()))).toList(),
				runs.findControl(runId, num).orElse(null));
	}

	/** the collisions of a run and of the data of its dataset, by code and level */
	public record Collisions(List<CheckCount> answers, List<CheckCount> data, boolean dataChecked) {
	}

	/**
	 * the collisions at a step, explain: what the model sees there, see TurnLanesCollisions.explain; answer: of the run,
	 * null when it said nothing
	 */
	public record StepChecks(List<Check> answers, List<Check> data, @JsonRawValue String explain, String answer) {
	}

	public Collisions collisions(long runId) {
		Run r = getRun(runId);
		return new Collisions(runs.countChecks(runId, r.datasetId, false), runs.countChecks(runId, r.datasetId, true),
				runs.hasDatasetChecks(r.datasetId));
	}

	/** data: the ones of the data of the dataset, else of the answers of the run */
	public List<CheckGroup> collisions(long runId, boolean data, String code, String level, String stage,
	                                   Boolean leftSide, int offset, int limit) {
		Run r = getRun(runId);
		return runs.findCheckGroups(runId, r.datasetId, data, text(code).isEmpty() ? null : code,
				text(level).isEmpty() ? null : level, text(stage).isEmpty() ? null : stage, leftSide, offset, limit);
	}

	/** how many rows collisions has, without the filters and with them */
	public CheckRows collisionRows(long runId, boolean data, String code, String level, String stage, Boolean leftSide) {
		Run r = getRun(runId);
		int total = runs.countCheckGroups(runId, r.datasetId, data, null, null, null, null, null).total();
		return runs.countCheckGroups(runId, r.datasetId, data, text(code).isEmpty() ? null : code,
				text(level).isEmpty() ? null : level, text(stage).isEmpty() ? null : stage, leftSide, total);
	}

	/** the trips of the row of collisions that the one of a code and lane at a step is in */
	public List<CheckTrip> collisionTrips(long runId, boolean data, long stepId, String code, Integer lane) {
		return runs.findCheckTrips(runId, getRun(runId).datasetId, data, stepId, code, lane);
	}

	/** of the run, or with no run of the data only */
	public StepChecks checks(Long runId, long stepId) {
		Step step = found(datasets.findStep(stepId), "step", stepId);
		List<Step> steps = datasets.findSteps(step.datasetId(), step.tripNum());
		Trip t = found(datasets.findTrip(step.datasetId(), step.tripNum()), "trip", step.tripNum());
		JsonObject explain = TurnLanesCollisions.explain(contexts(steps), step.num() - 1, t.leftSide());
		return new StepChecks(runId == null ? List.of() : runs.findChecks(runId, stepId), runs.findDatasetChecks(stepId),
				explain == null ? null : GSON.toJson(explain), runId == null ? null : runs.findStep(runId, stepId)
				.filter(x -> x.turn() != null).map(x -> instruction(x.turn(), x.lanes(), x.mute())).orElse(null));
	}

	/**
	 * run_check of a run made anew, and dataset_check of its dataset, for the runs before it and after a change of the
	 * checks; the run keeps its status
	 */
	public synchronized void check(long runId) {
		Run r = getRun(runId);
		checkState(!isActive(runId) && r.status == Status.DONE, "Run " + runId + " is " + r.status + ", not DONE");
		submit(runId, (id, status, error) -> {
			if (error != null) {
				log.warn("Turn-lanes: checking run " + id + " failed: " + error);
			}
		}, job -> {
			TurnLanesCollisions collisions = new TurnLanesCollisions();
			runs.deleteChecks(runId);
			runs.deleteDatasetChecks(r.datasetId);
			int done = 0;
			for (List<Trip> page; !(page = datasets.findTrips(r.datasetId, done, PAGE)).isEmpty(); done += page.size()) {
				job.phase = "Checking trip " + done;
				for (Trip t : page) {
					if (job.isCancelled()) {
						return null;
					}
					List<Step> steps = datasets.findSteps(r.datasetId, t.num());
					runs.insertChecks(runId, r.datasetId, collisions.trip(steps, contexts(steps),
							runs.findSteps(runId, t.num()), t.leftSide(), true));
				}
			}
			runs.insertChecks(runId, r.datasetId, collisions.crossings());
			runs.countCollisions(runId, r.datasetId, true);
			return null;
		});
	}

	// ---------------------------------------------------------------- driving

	private String drive(Dataset d, Run r, Job job) throws Exception {
		checkState(d.status == Status.DONE, "Dataset " + d.name + " is " + d.status + ", not DONE");
		checkMaps(d);
		if (r.source != Source.server) {
			builds.prepare(r.branch, p -> job.phase = p, job::isCancelled);
		}
		job.phase = null;
		String traceError = null;
		int done = 0, untraced = 0;
		TurnLanesCollisions collisions = new TurnLanesCollisions();
		// the data is checked by the first run of the dataset; a cancelled one leaves a part of it, a check makes it whole
		boolean data = !runs.hasDatasetChecks(d.id);
		try (Driver driver = r.source == Source.server ? new OwnDriver(d.profile) : new BuildDriver(d.profile, r, job)) {
			for (List<Trip> page; !(page = datasets.findTrips(d.id, done, PAGE)).isEmpty(); ) {
				for (Trip t : page) {
					if (job.isCancelled()) {
						return null;
					}
					String trip = String.join("\t", String.valueOf(t.num()), new File(d.obfFolder, t.obf()).getPath(),
							t.start(), t.end(), String.valueOf(t.leftSide()));
					JsonObject answer = answer(driver, r.ownRoutes ? trip : trip + "\t" + t.route());
					if (answer.has("traceError")) {
						traceError = answer.get("traceError").getAsString();
						untraced++;
					}
					List<Step> steps = datasets.findSteps(d.id, t.num());
					List<RunStep> results = results(r.id, steps, answer);
					Control control = r.ownRoutes || t.num() % CONTROL_EVERY != 1 ? null
							: new Control(t.num(), ownRouteDiffers(results, results(r.id, steps, answer(driver, trip))));
					List<Collision> found = collisions.trip(steps, contexts(steps), results, t.leftSide(), data);
					tx.executeWithoutResult(s -> {
						runs.insertSteps(r.id, t.num(), results);
						runs.insertChecks(r.id, d.id, found);
						if (control != null) {
							runs.insertControl(r.id, control);
						}
					});
					done++;
				}
			}
		}
		runs.insertChecks(r.id, d.id, collisions.crossings());
		runs.countCollisions(r.id, d.id, data);
		runs.countPlaces(r.id);
		return untraced == 0 ? null : "No trace of " + untraced + " trips: " + traceError;
	}

	private static JsonObject answer(Driver driver, String trip) throws IOException {
		JsonObject answer = GSON.fromJson(driver.drive(trip), JsonObject.class);
		if (answer.has("routeError")) {
			throw new IllegalStateException("Trip " + answer.get("num").getAsString() + ": "
					+ answer.get("routeError").getAsString() + OWN_ROUTES_HINT);
		}
		return answer;
	}

	/**
	 * Where the build's own route leaves the trip, null when it does not. The answers on the route it was given hold
	 * all the same: this only says that the build may route otherwise. Failing on both routes is no difference.
	 */
	static String ownRouteDiffers(List<RunStep> given, List<RunStep> own) {
		String onGiven = firstError(given), onOwn = firstError(own);
		if ((onGiven == null) == (onOwn == null)) {
			return null;
		}
		return onOwn != null ? onOwn : "Only the route of the dataset fails: " + onGiven;
	}

	private static String firstError(List<RunStep> results) {
		return results.stream().map(RunStep::error).filter(Objects::nonNull).findFirst().orElse(null);
	}

	/** the maps the dataset was made of, not newer ones under the same names: their roads are other ones */
	private static void checkMaps(Dataset d) throws IOException {
		for (ChangedMap m : TurnLanesGenService.changedMaps(d)) {
			File obf = new File(d.obfFolder, m.name());
			checkState(m.now() != null, "No map " + obf);
			throw new IllegalStateException(obf + " is of " + m.now() + ", the dataset was made on the one of " + m.made()
					+ ". Create Run makes a new version of the dataset");
		}
	}

	private interface Driver extends Closeable {
		/** @param trip a line as {@link TurnLanesRunner} takes it */
		String drive(String trip) throws IOException;
	}

	/** this server's code, in this JVM */
	private static class OwnDriver implements Driver {
		private final TurnLanesRunner runner;

		OwnDriver(String profile) throws ReflectiveOperationException {
			runner = new TurnLanesRunner(profile, GenerateTurnLanesTest.MEMORY_ROUTING_LIMIT_MB);
		}

		@Override
		public String drive(String trip) {
			return runner.drive(trip);
		}

		@Override
		public void close() throws IOException {
			try {
				runner.closeReader();
			} catch (ReflectiveOperationException e) {
				throw new IOException(e);
			}
		}
	}

	/** another build, in a JVM of its own */
	private class BuildDriver implements Driver {
		private final File logFile;
		private final Process process;
		private final Writer to;
		private final BufferedReader from;
		private boolean failed;

		BuildDriver(String profile, Run run, Job job) throws IOException {
			logFile = builds.log(run.id);
			process = builds.startRunner(run.branch, profile, logFile);
			job.onCancel = process::destroyForcibly;
			if (job.isCancelled()) {
				process.destroyForcibly(); // cancelled before it could be told how
			}
			to = new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8);
			from = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
		}

		@Override
		public String drive(String trip) throws IOException {
			String answer = null;
			try {
				to.write(trip + "\n");
				to.flush();
				answer = from.readLine();
			} catch (IOException e) {
				log.warn("Turn-lanes runner: " + e.getMessage());
			}
			if (answer == null) {
				failed = true;
				throw new IOException("The build stopped at trip " + trip.substring(0, trip.indexOf('\t')) + ", see " + logFile);
			}
			return answer;
		}

		@Override
		public void close() {
			// no more trips: the build ends by itself, and lets go of its log
			try {
				to.close();
				if (!process.waitFor(EXIT_S, TimeUnit.SECONDS)) {
					process.destroyForcibly();
				}
				if (!failed) {
					Files.deleteIfExists(logFile.toPath());
				}
			} catch (InterruptedException e) {
				process.destroyForcibly();
				Thread.currentThread().interrupt();
			} catch (IOException e) {
				// what is driven is driven
				process.destroyForcibly();
				log.warn("Turn-lanes runner: " + e.getMessage());
			}
		}
	}

	// ---------------------------------------------------------------- results

	/** a step as the build drove it */
	private record Driven(long in, long out, String node, JsonObject answer) {
		boolean isAt(Step s) {
			return in == s.inWay() && out == s.outWay() && node.equals(s.node());
		}

		boolean sameRoad() {
			return in == out;
		}
	}

	/**
	 * From this id on a way is not of OSM but a copy the map generator made for a restriction over several ways
	 * (osmand_via_copy, MultiViaRestrictions): 2^40 and more, or 2^35 and more as ObfConstants.getOsmId reads some.
	 */
	static final long VIA_COPY = 1L << 35;
	/** metres between a node of a copy and the one of the real road it stands for */
	private static final double COPY_NODE_M = 50;
	/** and between the two where the copies end, which is a node of the real roads */
	private static final double REJOIN_M = 5;

	/**
	 * What the build said at the steps of a trip. A route is cut into pieces of a road by the build too, so a step on
	 * one road may be missing in either of them. Where the build leaves the trip is the error of that step, and the
	 * steps after it have no result. A build that takes the real roads where the trip has their copies does not leave it.
	 */
	static List<RunStep> results(long runId, List<Step> steps, JsonObject answer) {
		if (answer.has("error")) {
			return List.of(error(runId, steps.get(0), answer.get("error").getAsString()));
		}
		boolean traceOk = answer.has("traceOk") && answer.get("traceOk").getAsBoolean();
		List<Driven> driven = new ArrayList<>();
		for (JsonElement e : answer.getAsJsonArray("steps")) {
			JsonObject j = e.getAsJsonObject();
			driven.add(new Driven(j.get("in").getAsLong(), j.get("out").getAsLong(), j.get("node").getAsString(), j));
		}
		List<RunStep> out = new ArrayList<>();
		int k = 0;
		for (int i = 0; i < steps.size(); i++) {
			Step s = steps.get(i);
			int at = k;
			while (at < driven.size() && driven.get(at).sameRoad() && !driven.get(at).isAt(s)) {
				at++;
			}
			boolean found = at < driven.size() && driven.get(at).isAt(s);
			if (!found && s.inWay() == s.outWay()) {
				out.add(silent(runId, s));
				continue;
			}
			if (!found && s.outWay() >= VIA_COPY) {
				int last = i;
				while (last < steps.size() - 1 && steps.get(last).outWay() >= VIA_COPY) {
					last++;
				}
				int rejoined = rejoin(steps.get(last), driven, k);
				List<RunStep> real = rejoined < 0 ? null
						: onRealRoads(runId, steps.subList(i, last + 1), driven.subList(k, rejoined + 1), traceOk);
				if (real != null) {
					out.addAll(real);
					i = last;
					k = rejoined + 1;
					continue;
				}
			}
			for (Driven extra : driven.subList(k, at)) {
				if (extra.answer.has("turn")) {
					out.add(error(runId, s, "An instruction where the trip has no step: " + extra.node));
					return out;
				}
			}
			if (!found) {
				out.add(error(runId, s, at == driven.size() ? "The route ends before it"
						: "Another route: " + driven.get(at).in + " -> " + driven.get(at).out + " at " + driven.get(at).node));
				return out;
			}
			out.add(result(runId, s, driven.get(at).answer, traceOk));
			k = at + 1;
		}
		for (Driven extra : driven.subList(k, driven.size())) {
			if (!extra.sameRoad() || extra.answer.has("turn")) {
				out.set(out.size() - 1, error(runId, steps.get(steps.size() - 1), "The route goes on: " + extra.in + " -> "
						+ extra.out + " at " + extra.node));
				break;
			}
		}
		return out;
	}

	/** where the build comes to the road the copies of the trip end at, from k on; -1 when it does not */
	private static int rejoin(Step end, List<Driven> driven, int k) {
		for (int i = k; i < driven.size(); i++) {
			Driven d = driven.get(i);
			if (d.out == end.outWay() && TurnLanesCauses.metres(d.node, end.node()) < REJOIN_M) {
				return i;
			}
		}
		return -1;
	}

	/**
	 * The steps of a trip over copies by what the build said on the real roads: each answer is of the nearest step, in
	 * their order, the last one of the last. A step without one is silent. Null when it is another way after all, or an
	 * instruction has no step.
	 */
	private static List<RunStep> onRealRoads(long runId, List<Step> steps, List<Driven> driven, boolean traceOk) {
		int last = steps.size() - 1;
		Driven[] at = new Driven[steps.size()];
		at[last] = driven.get(driven.size() - 1);
		int from = 0;
		for (Driven d : driven.subList(0, driven.size() - 1)) {
			boolean turn = d.answer.has("turn");
			int near = -1;
			double min = COPY_NODE_M;
			for (int i = from; i < last; i++) {
				double m = TurnLanesCauses.metres(d.node, steps.get(i).node());
				if (m < min && (at[i] == null || turn && !at[i].answer.has("turn"))) {
					min = m;
					near = i;
				}
			}
			if (near >= 0) {
				at[near] = d;
				from = near;
			} else if (turn || !d.sameRoad() && steps.stream().noneMatch(s -> TurnLanesCauses.metres(d.node, s.node()) < COPY_NODE_M)) {
				return null;
			}
		}
		List<RunStep> out = new ArrayList<>();
		for (int i = 0; i <= last; i++) {
			out.add(at[i] == null ? silent(runId, steps.get(i)) : result(runId, steps.get(i), at[i].answer, traceOk));
		}
		return out;
	}

	/** no segment of the build's route begins there */
	private static RunStep silent(long runId, Step s) {
		return new RunStep(runId, s.id(), null, null, false, null, null, null, false);
	}

	private static RunStep result(long runId, Step s, JsonObject a, boolean traceOk) {
		String trace = null;
		if (a.has("trace")) {
			JsonArray stages = new JsonArray(), after = a.getAsJsonArray("trace");
			for (int i = 0; i < after.size(); i++) {
				JsonArray stage = new JsonArray();
				stage.add(TurnLanesRunner.STAGES[i]);
				stage.add(after.get(i));
				stages.add(stage);
			}
			JsonObject j = new JsonObject();
			j.addProperty("ok", traceOk);
			j.add("stages", stages);
			trace = GSON.toJson(j);
		}
		if (!a.has("turn")) {
			return new RunStep(runId, s.id(), null, null, false, null, trace, null, true);
		}
		return new RunStep(runId, s.id(), a.get("turn").getAsString(),
				a.has("lanes") ? a.get("lanes").getAsString() : null, a.get("mute").getAsBoolean(),
				a.get("dist").getAsInt(), trace, null, true);
	}

	private static RunStep error(long runId, Step s, String error) {
		return new RunStep(runId, s.id(), null, null, false, null, null, error, null);
	}
}
