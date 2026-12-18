package net.osmand.server.api.turnlanes;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import javax.sql.DataSource;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ScriptUtils;

import com.google.gson.Gson;
import com.google.gson.JsonObject;

import net.osmand.server.TurnLanesRepositoryConfiguration;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Card;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Decision;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Label;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.View;
import net.osmand.server.api.turnlanes.TurnLanesGenService.DatasetRequest;
import net.osmand.server.api.turnlanes.TurnLanesRunService.StepChecks;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Assessment;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.DiffStep;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.LostTrip;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Verdict;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Dataset;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Trip;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckGroup;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Control;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.ControlPair;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run.Source;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunStep;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunTrip;

/** the services over a new turn-lanes.db, without maps and builds: the answers of the builds are written by hand */
public class TurnLanesServicesTest {

	private static final String CONTEXT = "{\"in\":{\"highway\":\"primary\",\"lanes\":\"2\"},\"out\":{\"highway\":"
			+ "\"primary\",\"lanes\":\"2\"},\"angle\":-85,\"angle_far\":-88,\"bearing_in\":0,\"bearing_out\":275,"
			+ "\"length\":300,\"attached\":[{\"highway\":\"primary\",\"angle\":2,\"can_enter\":true}]}";

	@Rule
	public TemporaryFolder tmp = new TemporaryFolder();

	private JdbcTemplate jdbc;
	private TurnLanesDatasetRepository datasets;
	private TurnLanesRunRepository runs;
	private TurnLanesGenService gen;
	private TurnLanesRunService runService;
	private TurnLanesAssessmentService service;

	@Before
	public void open() throws Exception {
		DriverManagerDataSource ds = new DriverManagerDataSource("jdbc:sqlite:" + new File(tmp.getRoot(), "t.db")
				+ "?foreign_keys=on&busy_timeout=10000&transaction_mode=IMMEDIATE");
		ds.setDriverClassName("org.sqlite.JDBC");
		TurnLanesRepositoryConfiguration.initialize(ds);
		jdbc = new JdbcTemplate(ds);
		datasets = new TurnLanesDatasetRepository(jdbc);
		runs = new TurnLanesRunRepository(jdbc);
		TurnLanesAssessmentRepository assessments = new TurnLanesAssessmentRepository(jdbc);
		gen = wire(new TurnLanesGenService(), ds, assessments);
		runService = wire(new TurnLanesRunService(), ds, assessments);
		service = wire(new TurnLanesAssessmentService(), ds, assessments);
	}

	private <T extends TurnLanesBaseService> T wire(T s, DataSource ds, TurnLanesAssessmentRepository assessments) {
		s.datasets = datasets;
		s.runs = runs;
		s.assessments = assessments;
		s.setDataSource(ds);
		return s;
	}

	/** n trips of two steps, the second one at the place of the trip modulo places */
	private Dataset dataset(int trips, int places) {
		return dataset(trips, places, CONTEXT);
	}

	private Dataset dataset(int trips, int places, String context) {
		Dataset d = new Dataset();
		d.name = "test";
		d.labels = "";
		d.obfFolder = tmp.getRoot().getPath();
		d.obfPrefixes = "";
		d.limitTrips = trips;
		d.profile = "car";
		d.minKm = 2.0;
		d.maxKm = 20.0;
		d.created = 1;
		d.status = Status.QUEUED;
		datasets.insert(d);
		for (int t = 1; t <= trips; t++) {
			int place = 100 + t % places;
			datasets.insertTrip(new Trip(d.id, t, 1, "1.000000, 1.000000", "2.000000, 2.000000", false, "x.obf", null),
					List.of(new Step(0, d.id, t, 1, 1, 2, "1.100000, 1.100000", context),
							new Step(0, d.id, t, 2, 2, place, "1.200000, 1.200000", context)));
		}
		datasets.setStatus(d.id, Status.DONE, null);
		return d;
	}

	private Run run(Dataset d, String branch, String turn, String lanes) {
		Run r = new Run();
		r.datasetId = d.id;
		r.source = Source.night;
		r.branch = branch;
		r.created = 1;
		r.status = Status.RUNNING;
		runs.insert(r);
		for (Trip t : datasets.findTrips(d.id, 0, 1000)) {
			List<RunStep> results = new ArrayList<>();
			for (Step s : datasets.findSteps(d.id, t.num())) {
				results.add(s.num() == 1 ? new RunStep(r.id, s.id(), null, null, false, null, null, null, true)
						: new RunStep(r.id, s.id(), turn, lanes, false, 100, null, null, true));
			}
			runs.insertSteps(r.id, t.num(), results);
		}
		runs.setStatus(r.id, Status.DONE, null);
		return r;
	}

	/** a build that leaves a trip at its second step */
	private void lose(Dataset d, Run r, int trip) {
		jdbc.update("UPDATE run_step SET turn = NULL, lanes = NULL, error = 'x' WHERE run_id = ? AND step_id = ?", r.id,
				datasets.findSteps(d.id, trip).get(1).id());
	}

	private List<Integer> trips(Diff d) {
		return d.steps.stream().map(DiffStep::trip).toList();
	}

	private static Decision decision(Boolean approved, String comment) {
		Decision x = new Decision();
		x.approved = approved;
		x.comment = comment;
		return x;
	}

	private static Label label(Verdict verdict, String expect) {
		Label l = new Label();
		l.verdict = verdict;
		l.expect = expect;
		return l;
	}

	/** a lane to the left marked for the route to the right is found when a run is checked */
	@Test
	public void checks() throws InterruptedException {
		// the route turns right at the second step, a road to the left there
		Dataset d = dataset(2, 1, "{\"in\":{\"highway\":\"primary\",\"oneway\":\"yes\",\"lanes\":\"2\","
				+ "\"turn:lanes\":\"left|right\"},\"out\":{\"highway\":\"primary\"},\"angle\":85,\"bearing_in\":0,"
				+ "\"bearing_out\":85,\"length\":300,\"attached\":[{\"way\":7,\"angle\":-85,\"can_enter\":true}]}");
		Run wrong = run(d, "a", "TR", "+TL|+TR"), right = run(d, "b", "TR", "TL|+TR");
		for (Run r : List.of(wrong, right)) {
			runService.check(r.id);
			for (int i = 0; i < 100 && runService.isActive(r.id); i++) {
				Thread.sleep(50);
			}
		}
		Assert.assertEquals("at the second step of both trips", List.of("ACTIVE_IMPOSSIBLE 0 PROOF", "ACTIVE_IMPOSSIBLE 0 PROOF"), jdbc.queryForList(
				"SELECT code || ' ' || lane || ' ' || level FROM run_check WHERE run_id = ?", String.class, wrong.id));
		Assert.assertEquals(0, count("run_check WHERE run_id = " + right.id));
		Assert.assertEquals("a check keeps the status", Status.DONE, runService.getRun(wrong.id).status);
	}

	/** what is wrong in the data goes to the dataset, once, whatever a run says; the place is explained by its exits */
	@Test
	public void dataChecks() throws InterruptedException {
		// three lanes, two arrows: both steps of both trips, two places
		Dataset d = dataset(2, 1, "{\"in\":{\"highway\":\"primary\",\"oneway\":\"yes\",\"lanes\":\"3\","
				+ "\"turn:lanes\":\"left|right\"},\"out\":{\"highway\":\"primary\"},\"angle\":85,\"bearing_in\":0,"
				+ "\"bearing_out\":85,\"length\":300,\"attached\":[{\"way\":7,\"angle\":-85,\"can_enter\":true}]}");
		Run a = run(d, "a", "TR", "TL|+TR"), b = run(d, "b", "TR", "TL|+TR");
		for (Run r : List.of(a, b)) {
			runService.check(r.id);
			for (int i = 0; i < 100 && runService.isActive(r.id); i++) {
				Thread.sleep(50);
			}
		}
		Assert.assertEquals("not twice for two runs", List.of("LANE_COUNT"), jdbc.queryForList(
				"SELECT DISTINCT code FROM dataset_check WHERE dataset_id = ?", String.class, d.id));
		Assert.assertEquals(0, count("run_check"));
		Assert.assertEquals("[CheckCount[code=LANE_COUNT, level=null, rows=4, places=2]]", runService.collisions(b.id).data().toString());
		List<CheckGroup> groups = runService.collisions(b.id, true, null, null, null, null, 0, 10);
		Assert.assertEquals("two places, two trips each", List.of(2, 2), groups.stream().map(CheckGroup::trips).toList());
		CheckGroup second = groups.stream().filter(g -> g.stepNum() == 2).findFirst().orElseThrow();
		StepChecks x = runService.checks(b.id, second.stepId());
		Assert.assertEquals(List.of(), x.answers());
		Assert.assertEquals("LANE_COUNT", x.data().get(0).code());
		JsonObject explain = new Gson().fromJson(x.explain(), JsonObject.class);
		Assert.assertEquals("left to right, at the last step", "[\"U-turn\",\"-85°\",\"on\"]",
				explain.get("exits").toString());
	}

	@Test
	public void assessmentFromRunsToDecision() {
		Dataset d = dataset(40, 4);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		View v = service.create(a.id, b.id);
		Assert.assertEquals(4, v.estimate().diffs());
		Assert.assertEquals("a trip counts once at its place", 40, v.estimate().weight());
		Assert.assertEquals(4, v.estimate().sampled());
		Assert.assertEquals(TurnLanesEstimate.Zone.NONE, v.estimate().zone());
		Assert.assertEquals("the same one again", 1, service.list().size() + 0 * service.create(a.id, b.id).estimate().diffs());

		List<Diff> diffs = service.diffs(a.id, b.id, null);
		Diff first = diffs.get(0);
		Assert.assertEquals("T2", first.type);
		Assert.assertEquals(10, first.weight);
		Assert.assertEquals("the trips of the weight", 10, first.steps.size());
		Assert.assertTrue(first.steps.contains(new DiffStep(first.stepId, first.tripNum, 2)));
		Card c = service.label(first.id, null, label(Verdict.RED, "TL:+TL|C"), "me");
		Assert.assertEquals("A was right", Verdict.RED, c.diff().verdict);
		Assert.assertEquals(0, c.diff().distA, 0);
		for (Diff x : diffs.subList(1, 4)) {
			Assert.assertEquals(Verdict.GREEN, service.label(x.id, null, label(Verdict.GREEN, "TL:+TL|+C"), "me").diff().verdict);
		}
		Assessment listed = service.list().get(0);
		Assert.assertEquals("two steps a trip", 80, gen.getDataset(d.id).nodes);
		Run ra = runService.list(d.id).get(1);
		Assert.assertEquals(List.of(80, 40, 80), List.of(ra.nodes, ra.instructions, ra.segments));
		Assert.assertEquals(List.of(80, 40, 40, 80, 80), List.of(listed.nodes, listed.instructionsA, listed.instructionsB,
				listed.segmentsA, listed.segmentsB));
		Assert.assertEquals("without opening it", 0.25, listed.estimation, 1e-9);
		Assert.assertEquals("FAIL", listed.zone);
		Assert.assertEquals(List.of(4, 40, 0, 4, 0), List.of(listed.diffs, listed.weight, listed.t1, listed.t2, listed.t3));
		Assert.assertEquals(List.of(4, 4, 3, 0, 1), List.of(listed.sampled, listed.labelled, listed.green, listed.yellow,
				listed.red));
		v = service.open(a.id, b.id, null);
		Assert.assertEquals(0.25, v.estimate().red(), 1e-9);
		Assert.assertEquals(TurnLanesEstimate.Zone.FAIL, v.estimate().zone());
		conflict(() -> runService.delete(a.id));
		conflict(() -> gen.delete(d.id));

		refused(() -> service.decide(a.id, b.id, decision(false, null), "me"));
		Assert.assertTrue(service.decide(a.id, b.id, decision(false, "too many red"), "me").readOnly());
		conflict(() -> service.label(first.id, null, label(Verdict.RED, "none"), "me"));
		conflict(() -> service.extend(a.id, b.id, 10));
		conflict(() -> service.delete(a.id, b.id, null));
		service.decide(a.id, b.id, decision(null, null), "me");
		service.delete(a.id, b.id, null);
		Assert.assertEquals(0, count("diff_step"));
		runService.delete(a.id);
		runService.delete(b.id);
		gen.delete(d.id);
		Assert.assertTrue(gen.list().isEmpty());
	}

	/**
	 * Four trips with the same answers at one node: 1 and 2 turn left 100 m on, 3 right; 4 turns as 1 does and then, out
	 * of sight, another way. What is right for 1 says nothing of 3.
	 */
	private Dataset fork() {
		Dataset d = dataset(1, 1);
		datasets.setStatus(d.id, Status.RUNNING, null);
		int[][] ways = {{3, 5}, {3, 5}, {4, 5}, {3, 6}};
		String near = CONTEXT.replace("\"length\":300", "\"length\":100");
		for (int t = 2; t <= 5; t++) {
			int next = ways[t - 2][0], far = ways[t - 2][1];
			datasets.insertTrip(new Trip(d.id, t, 1, "1.000000, 1.000000", "2.000000, 2.000000", false, "x.obf", null),
					List.of(new Step(0, d.id, t, 1, 1, 2, "1.100000, 1.100000", CONTEXT),
							new Step(0, d.id, t, 2, 2, 7, "1.200000, 1.200000", near),
							new Step(0, d.id, t, 3, 7, next, "1.300000, 1.300000", CONTEXT.replace("300", "500")),
							new Step(0, d.id, t, 4, next, far, "1.400000, 1.400000", CONTEXT)));
		}
		datasets.setStatus(d.id, Status.DONE, null);
		return d;
	}

	/** answers at the second step of the trips of fork(), none at the others */
	private Run forkRun(Dataset d, String branch, String lanes) {
		Run r = run(d, branch, "C", lanes);
		jdbc.update("UPDATE run_step SET turn = NULL, lanes = NULL WHERE run_id = ? AND step_id NOT IN "
				+ "(SELECT id FROM step WHERE num = 2 AND trip_num > 1)", r.id);
		return r;
	}

	@Test
	public void sameAnswersOnAnotherWayOn() {
		Dataset d = fork();
		Run a = forkRun(d, "a", "+C|C"), b = forkRun(d, "b", "C|+C");
		View v = service.create(a.id, b.id);
		List<Diff> diffs = service.diffs(a.id, b.id, null);
		Assert.assertEquals(2, v.estimate().diffs());
		Assert.assertEquals(4, v.estimate().weight());
		Diff left = diffs.stream().filter(x -> x.weight == 3).findFirst().orElseThrow();
		Diff right = diffs.stream().filter(x -> x.weight == 1).findFirst().orElseThrow();
		Assert.assertEquals(List.of(2, 3, 5), trips(left));
		Assert.assertEquals(List.of(4), trips(right));
		service.label(left.id, null, label(Verdict.GREEN, "C:C|+C"), "me");
		service.label(right.id, null, label(Verdict.RED, "C:+C|C"), "me");
		Assert.assertEquals(0.25, service.open(a.id, b.id, null).estimate().red(), 1e-9);
	}

	/** the trips look the same, but people gave them other answers: neither of the two goes to the third one */
	@Test
	public void twoRightAnswersForTheSameTrips() {
		Dataset d = fork();
		Run a = forkRun(d, "a", "+C|C"), b = forkRun(d, "b", "C|+C"), c = forkRun(d, "c", "+C|+C");
		service.create(a.id, b.id);
		Diff left = service.diffs(a.id, b.id, null).stream().filter(x -> x.weight == 3).findFirst().orElseThrow();
		service.label(left.id, null, label(Verdict.GREEN, "C:C|+C"), "me");
		service.create(b.id, c.id);
		Assert.assertEquals("one known answer is the one of all the trips", List.of(3, 1),
				service.diffs(b.id, c.id, null).stream().map(x -> x.weight).toList());
		long other = datasets.findSteps(d.id, 3).get(1).id();
		jdbc.update("UPDATE diff SET step_id = ?, expect = 'C:+C|C' WHERE expect IS NULL AND run_a = ?", other, a.id);
		Run e = forkRun(d, "e", "C|C");
		service.create(b.id, e.id);
		List<Diff> diffs = service.diffs(b.id, e.id, null);
		Assert.assertEquals(List.of(1, 1, 1, 1), diffs.stream().map(x -> x.weight).toList());
		Assert.assertEquals("every trip is of one of them", List.of(2, 3, 4, 5),
				diffs.stream().flatMap(x -> trips(x).stream()).sorted().toList());
		Assert.assertEquals(2, diffs.stream().filter(x -> x.expect != null).map(x -> x.expect).distinct().count());
		Assert.assertEquals(2, diffs.stream().filter(x -> x.expect == null).count());
	}

	/** the answer marked on one fix is the answer on the next one, with the verdict counted again */
	@Test
	public void knownAnswerGoesToTheNextFix() {
		Dataset d = dataset(3, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C"), c = run(d, "c", "TR", "C|+TR");
		service.create(a.id, b.id);
		Diff marked = service.diffs(a.id, b.id, null).get(0);
		service.label(marked.id, null, label(Verdict.RED, "TL:+TL|C"), "me");
		service.create(b.id, c.id);
		Diff next = service.diffs(b.id, c.id, null).get(0);
		Assert.assertEquals("TL:+TL|C", next.expect);
		Assert.assertEquals("where it is from", List.of("me", true), List.of(next.author, next.updated != null));
		Assert.assertNull("only a person gives it", next.verdict);
		Assert.assertEquals(1, next.prob, 0);
		Assert.assertEquals("T1", next.type);
		Assert.assertTrue("nobody gave it here", next.carried);
		Assessment open = service.list().stream().filter(x -> x.runA == b.id).findFirst().orElseThrow();
		Assert.assertEquals("it waits for a verdict", List.of(1, 0), List.of(open.sampled, open.labelled));
		Assert.assertNull("nothing is marked in it", open.marked);
		Assert.assertFalse(service.diffs(a.id, b.id, null).get(0).carried);
		Diff confirmed = service.label(next.id, null, label(Verdict.YELLOW, "TL:+TL|C"), "you").diff();
		Assert.assertFalse(confirmed.carried);
		Assert.assertEquals("as given, not by the expected answer", Verdict.YELLOW, confirmed.verdict);
		Assert.assertEquals(1, confirmed.prob, 0);

		// one counted by the server before goes over to new rules without the verdict, a given one with it
		int old = TurnLanesRules.VERSION - 1;
		jdbc.update("INSERT INTO assessment(run_a, run_b, rules_ver, created) SELECT run_a, run_b, ?, created FROM assessment", old);
		jdbc.update("UPDATE diff SET rules_ver = ?", old);
		jdbc.update("DELETE FROM assessment WHERE rules_ver = ?", TurnLanesRules.VERSION);
		service.create(b.id, c.id);
		Assert.assertEquals(Verdict.YELLOW, service.diffs(b.id, c.id, null).get(0).verdict);
		service.delete(b.id, c.id, TurnLanesRules.VERSION);
		jdbc.update("UPDATE diff SET carried = 1 WHERE id = ?", next.id);
		service.create(b.id, c.id);
		Diff again = service.diffs(b.id, c.id, null).get(0);
		Assert.assertNull(again.verdict);
		Assert.assertEquals("TL:+TL|C", again.expect);
		Assert.assertTrue(again.carried);
	}

	/** only a person gives a verdict, and nothing is saved without it */
	@Test
	public void verdictIsGivenNotCounted() {
		Dataset d = dataset(3, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		service.create(a.id, b.id);
		long diff = service.diffs(a.id, b.id, null).get(0).id;
		refused(() -> service.label(diff, null, label(null, "TL:+TL|C"), "me"));
		Label comment = label(null, null);
		comment.comment = "why";
		refused(() -> service.label(diff, null, comment, "me"));
		Assert.assertNull(service.card(diff, null).diff().verdict);
		Diff marked = service.label(diff, null, label(Verdict.GREEN, ""), "me").diff();
		Assert.assertEquals(Verdict.GREEN, marked.verdict);
		Assert.assertNull("it is optional", marked.expect);
		refused(() -> service.label(diff, null, label(null, ""), "me"));
		refused(() -> service.label(diff, null, label(null, null), "me"));
		Assert.assertEquals("as it was", List.of(Verdict.GREEN, "me"),
				List.of(service.card(diff, null).diff().verdict, service.card(diff, null).diff().author));
	}

	/** a diff is shown at the trip it was looked for in, and marked for all of them */
	@Test
	public void diffAtEachOfItsSteps() {
		Dataset d = dataset(3, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		service.create(a.id, b.id);
		Diff diff = service.diffs(a.id, b.id, null).get(0);
		for (DiffStep s : diff.steps) {
			Card c = service.card(diff.id, s.stepId());
			Assert.assertEquals(List.of(s.trip(), s.step()), List.of(c.trip().num(), c.step().num()));
			Assert.assertEquals(s.stepId(), c.a().result().stepId());
			Assert.assertEquals(List.of(1, 2, 3), trips(c.diff()));
		}
		Assert.assertEquals(diff.tripNum, service.card(diff.id, null).trip().num());
		Assert.assertEquals(3, service.label(diff.id, diff.steps.get(2).stepId(), label(Verdict.RED, "TL:+TL|C"), "me").trip().num());
		Assert.assertEquals(Verdict.RED, service.card(diff.id, null).diff().verdict);
		refused(() -> service.card(diff.id, datasets.findSteps(d.id, 1).get(0).id()));
		refused(() -> service.card(999999, null));
	}

	/** the diffs of a file older than diff_step get their steps again, and keep what was marked on them */
	@Test
	public void stepsOfOlderDiffs() {
		Dataset d = dataset(5, 2);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		service.create(a.id, b.id);
		Diff marked = service.diffs(a.id, b.id, null).get(0);
		service.label(marked.id, null, label(Verdict.RED, "TL:+TL|C"), "me");
		List<List<Integer>> steps = service.diffs(a.id, b.id, null).stream().map(this::trips).toList();
		Assert.assertEquals(5, steps.stream().mapToInt(List::size).sum());
		jdbc.update("DELETE FROM diff_step");
		jdbc.update("UPDATE assessment SET changed = 0");

		TurnLanesAssessmentService restarted = wire(new TurnLanesAssessmentService(), jdbc.getDataSource(),
				new TurnLanesAssessmentRepository(jdbc));
		Assert.assertEquals(5, restarted.list().get(0).changed);
		List<Diff> diffs = restarted.diffs(a.id, b.id, null);
		Assert.assertEquals(steps, diffs.stream().map(this::trips).toList());
		Assert.assertEquals(Verdict.RED, restarted.card(marked.id, null).diff().verdict);
	}

	/** the same difference twice on one trip is two steps of it, and one trip of the weight */
	@Test
	public void tripWithADifferenceTwice() {
		Dataset d = dataset(1, 1);
		datasets.insertTrip(new Trip(d.id, 2, 1, "1.000000, 1.000000", "2.000000, 2.000000", false, "x.obf", null),
				List.of(new Step(0, d.id, 2, 1, 1, 2, "1.100000, 1.100000", CONTEXT),
						new Step(0, d.id, 2, 2, 2, 100, "1.200000, 1.200000", CONTEXT.replace("300", "500")),
						new Step(0, d.id, 2, 3, 100, 1, "1.300000, 1.300000", CONTEXT.replace("300", "500")),
						new Step(0, d.id, 2, 4, 1, 2, "1.100000, 1.100000", CONTEXT),
						new Step(0, d.id, 2, 5, 2, 100, "1.200000, 1.200000", CONTEXT.replace("300", "500"))));
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		jdbc.update("UPDATE run_step SET turn = NULL, lanes = NULL WHERE step_id IN (SELECT id FROM step WHERE num = 3 "
				+ "OR num = 4 OR trip_num = 1)");
		service.create(a.id, b.id);
		List<Diff> diffs = service.diffs(a.id, b.id, null);
		Assert.assertEquals(1, diffs.size());
		Assert.assertEquals(1, diffs.get(0).weight);
		Assert.assertEquals(1, service.list().get(0).changed);
		Assert.assertEquals(List.of(2, 5), diffs.get(0).steps.stream().map(DiffStep::step).toList());
	}

	/** one marked of three is not enough to let a fix in, and may be enough to turn it down */
	@Test
	public void approvedByTheWholeSample() {
		Dataset d = dataset(3, 3);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		service.create(a.id, b.id);
		List<Diff> diffs = service.diffs(a.id, b.id, null);
		Assert.assertEquals("trips with a difference", 3, service.list().get(0).changed);
		service.label(diffs.get(0).id, null, label(Verdict.GREEN, "TL:+TL|+C"), "me");
		conflict(() -> service.decide(a.id, b.id, decision(true, "one is fine"), "me"));
		Assert.assertNull("nothing of it is kept", service.list().get(0).approved);
		Assert.assertFalse(service.decide(a.id, b.id, decision(false, "one is enough"), "me").assessment().approved);
		service.decide(a.id, b.id, decision(null, null), "me");
		service.label(diffs.get(1).id, null, label(Verdict.GREEN, "TL:+TL|+C"), "me");
		service.label(diffs.get(2).id, null, label(Verdict.GREEN, "TL:+TL|+C"), "me");
		Assert.assertTrue(service.decide(a.id, b.id, decision(true, "all are fine"), "me").assessment().approved);
	}

	/** its decision can not be taken off under new rules: it is deleted with it, and its runs can go then, not the dataset */
	@Test
	public void decidedUnderOldRulesIsDeleted() {
		Dataset d = dataset(3, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		service.create(a.id, b.id);
		service.decide(a.id, b.id, decision(false, "not ready"), "me");
		conflict(() -> service.delete(a.id, b.id, null));
		int old = TurnLanesRules.VERSION - 1;
		// as if the rules changed after it was decided
		jdbc.update("INSERT INTO assessment(run_a, run_b, rules_ver, approved, comment, author, created, updated) "
				+ "SELECT run_a, run_b, ?, approved, comment, author, created, updated FROM assessment", old);
		jdbc.update("UPDATE diff SET rules_ver = ?", old);
		jdbc.update("DELETE FROM assessment WHERE rules_ver = ?", TurnLanesRules.VERSION);
		conflict(() -> service.decide(a.id, b.id, decision(null, null), "me"));
		conflict(() -> runService.delete(a.id));
		service.delete(a.id, b.id, old);
		Assert.assertEquals(List.of(0, 0), List.of(count("assessment"), count("diff")));
		runService.delete(a.id);
		runService.delete(b.id);
		Assert.assertEquals("the dataset stays", 1, gen.list().size());
	}

	/** the builds answer the same where both drove, and B drives a third of the trips only: it is not "no diffs" */
	@Test
	public void lostTripsWithoutDiffs() {
		Dataset d = dataset(6, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|C"), c = run(d, "c", "TL", "+TL|C");
		for (int t = 1; t <= 4; t++) {
			lose(d, b, t);
		}
		lose(d, a, 4);
		View v = service.create(a.id, b.id);
		Assessment s = service.list().get(0);
		Assert.assertEquals("trips, rerouted, lost by A alone, by B alone, diffs", List.of(6, 4, 0, 3, 0),
				List.of(s.trips, s.rerouted, s.lostA, s.lostB, s.diffs));
		Assert.assertEquals("LOST", s.zone);
		Assert.assertEquals("of the two trips neither lost", List.of(4, 2, 2), List.of(s.nodes, s.instructionsA, s.instructionsB));
		Assert.assertEquals(TurnLanesEstimate.Zone.LOST, v.estimate().zone());
		Assert.assertTrue(v.estimate().explanation().toString(), v.estimate().explanation().get(1).contains("B alone lost 3"));
		Assert.assertEquals(List.of(new LostTrip(1, 2, null, "x"), new LostTrip(2, 2, null, "x"),
				new LostTrip(3, 2, null, "x"), new LostTrip(4, 2, "x", "x")), service.lost(a.id, b.id));
		Assert.assertEquals("what A alone lost is no harm of the fix", TurnLanesEstimate.Zone.NONE,
				service.create(b.id, c.id).estimate().zone());
	}

	/** the server puts all the trips in order, the page has only a part of them; the ones without a value are the last */
	@Test
	public void tripsInOrder() {
		Dataset d = dataset(3, 1);
		datasets.insertTrip(new Trip(d.id, 4, 1, "1.000000, 1.000000", "2.000000, 2.000000", false, "y.obf", null),
				List.of(new Step(0, d.id, 4, 1, 1, 2, "1.100000, 1.100000", CONTEXT.replace("300", "900"))));
		Run r = run(d, "a", "TL", "+TL|C");
		lose(d, r, 2);
		Assert.assertEquals(List.of(4, 1), gen.trips(d.id, null, "length", true, 0, 2).stream().map(x -> x.num()).toList());
		Assert.assertEquals(List.of(4, 3), gen.trips(d.id, null, "num", true, 0, 2).stream().map(x -> x.num()).toList());
		for (boolean desc : new boolean[] {false, true}) {
			Assert.assertEquals(2, runService.trips(r.id, false, false, "error", desc, 0, 10).get(0).num());
		}
		Assert.assertEquals(List.of(1, 3, 2, 4), runService.trips(r.id, false, false, "instructions", true, 0, 10).stream()
				.map(x -> x.num()).toList());
		for (String sort : new String[] {"obf", "steps"}) {
			Assert.assertEquals(4, runService.trips(r.id, false, false, sort, true, 0, 10).size());
		}
		refused(() -> gen.trips(d.id, null, "num; DROP TABLE trip", false, 0, 10));
		refused(() -> runService.trips(r.id, false, false, "t.num", false, 0, 10));
	}

	@Test
	public void wrongRequests() {
		Dataset d = dataset(2, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C"), other = run(dataset(2, 1), "a", "TL", null);
		refused(() -> service.create(a.id, a.id));
		refused(() -> service.create(a.id, other.id));
		refused(() -> service.create(a.id, 777));
		service.create(a.id, b.id);
		long diff = service.diffs(a.id, b.id, null).get(0).id;
		refused(() -> service.label(diff, null, label(Verdict.RED, "left"), "me"));
		runs.setStatus(b.id, Status.FAILED, "x");
		conflict(() -> service.create(b.id, a.id));
	}

	/** the sample grows in every class, and no more than there is */
	@Test
	public void extendTheSample() {
		Dataset d = dataset(120, 120);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		Assert.assertEquals(TurnLanesEstimate.SAMPLE, service.create(a.id, b.id).estimate().sampled());
		Assert.assertEquals(60, service.extend(a.id, b.id, 10).estimate().sampled());
		Assert.assertEquals(120, service.extend(a.id, b.id, 100).estimate().sampled());
		for (Diff x : service.diffs(a.id, b.id, null)) {
			Assert.assertTrue(x.prob > 0 && x.prob < 1);
		}
	}

	@Test
	public void answersAreMatchedToSteps() {
		List<Step> steps = List.of(new Step(1, 1, 1, 1, 10, 10, "a", "{}"), new Step(2, 1, 1, 2, 10, 20, "b", "{}"),
				new Step(3, 1, 1, 3, 20, 30, "c", "{}"));
		// the build cuts road 20 once more and does not cut road 10
		List<RunStep> r = TurnLanesRunService.results(5, steps, answer("[{'in':10,'out':20,'node':'b','turn':'TL',"
				+ "'lanes':'+TL|C','mute':true,'dist':7,'trace':['TL',null,'','TL','TL','[MUTE] TL']},"
				+ "{'in':20,'out':20,'node':'x'},{'in':20,'out':30,'node':'c'}]"));
		Assert.assertEquals(3, r.size());
		Assert.assertTrue(r.stream().allMatch(x -> x.error() == null));
		Assert.assertEquals("TL", r.get(1).turn());
		Assert.assertTrue(r.get(1).mute());
		Assert.assertTrue(r.get(1).trace(), r.get(1).trace().contains("[\"getTurnInfo\",\"TL\"]"));
		Assert.assertNull(r.get(2).turn());
		Assert.assertEquals("road 10 is not cut at a", Arrays.asList(false, true, true),
				r.stream().map(RunStep::segmentStart).toList());
		r = TurnLanesRunService.results(5, steps, answer("[{'in':10,'out':10,'node':'a'},{'in':10,'out':20,'node':'b'},"
				+ "{'in':20,'out':30,'node':'c'}]"));
		Assert.assertEquals("now it is, silently", Arrays.asList(true, true, true),
				r.stream().map(RunStep::segmentStart).toList());
		Assert.assertNull(r.get(0).turn());

		r = TurnLanesRunService.results(5, steps, answer("[{'in':10,'out':20,'node':'b'},{'in':20,'out':40,'node':'c'}]"));
		Assert.assertEquals(3, r.size());
		Assert.assertEquals("Another route: 20 -> 40 at c", r.get(2).error());
		Assert.assertNull("not driven there", r.get(2).segmentStart());
		r = TurnLanesRunService.results(5, steps, answer("[{'in':10,'out':20,'node':'b'}]"));
		Assert.assertEquals("The route ends before it", r.get(2).error());
		r = TurnLanesRunService.results(5, steps, answer("[{'in':10,'out':20,'node':'b'},{'in':20,'out':30,'node':'c'},"
				+ "{'in':30,'out':40,'node':'d'}]"));
		Assert.assertEquals(3, r.size());
		Assert.assertEquals("The route goes on: 30 -> 40 at d", r.get(2).error());
		r = TurnLanesRunService.results(5, steps, new Gson().fromJson("{'error':'No route'}", JsonObject.class));
		Assert.assertEquals(1, r.size());
		Assert.assertEquals(1, r.get(0).stepId());
	}

	/** the lists of the page: trips by map, a run with a trip it drove otherwise, and a diff without that trip */
	@Test
	public void lists() {
		Dataset d = dataset(5, 1);
		datasets.insertTrip(new Trip(d.id, 6, 1, "1.000000, 1.000000", "2.000000, 2.000000", false, "y.obf", null),
				List.of(new Step(0, d.id, 6, 1, 1, 2, "1.100000, 1.100000", CONTEXT)));
		datasets.setObfs(d.id, "[{\"name\":\"x.obf\",\"date\":\"2026-12-01 02:00\",\"hash\":\"1\"}]");
		Assert.assertEquals("[ObfTrips[name=x.obf, date=2026-12-01 02:00, trips=5, steps=10], "
				+ "ObfTrips[name=y.obf, date=null, trips=1, steps=1]]", gen.obfs(d.id).toString());
		Assert.assertEquals(5, gen.trips(d.id, "x.obf", null, false, 0, 10).size());
		Assert.assertEquals(6, gen.trips(d.id, null, null, false, 0, 10).size());
		Assert.assertEquals(600, gen.trips(d.id, null, null, false, 0, 1).get(0).length());

		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		Assert.assertEquals(0, runService.getRun(b.id).rerouted);
		lose(d, b, 3);
		Assert.assertEquals(1, runService.getRun(b.id).rerouted);
		Assert.assertEquals(6, runService.trips(b.id, false, false, null, false, 0, 10).size());
		Assert.assertEquals(3, runService.trips(b.id, true, false, null, false, 0, 10).get(0).num());
		Assessment s = service.create(a.id, b.id).assessment();
		Assert.assertEquals("B alone lost it", List.of(6, 1, 0, 1), List.of(s.trips, s.rerouted, s.lostA, s.lostB));
		Diff diff = service.diffs(a.id, b.id, null).get(0);
		Assert.assertEquals(List.of(1, 2, 4, 5), trips(diff));
		service.label(diff.id, null, label(Verdict.GREEN, "TL:+TL|+C"), "me");
		Assert.assertEquals(TurnLanesEstimate.Zone.LOST, service.open(a.id, b.id, null).estimate().zone());
		Assert.assertEquals("without opening it", "LOST", service.list().get(0).zone);
	}

	/** a build is given the routes of the dataset when it has them, unless it is asked to find its own */
	@Test
	public void routesOfARun() {
		Dataset old = datasets.find(dataset(1, 1).id).orElseThrow();
		Assert.assertFalse(old.routes);
		TurnLanesRunService.RunRequest req = new TurnLanesRunService.RunRequest();
		req.datasetId = old.id;
		req.source = Source.server;
		req.branch = "b";
		req.commit = "";
		refused(() -> runService.create(req));
		jdbc.update("UPDATE trip SET route = '1,1 2,2 1,1 7:0:1' WHERE dataset_id = ?", old.id);
		Assert.assertTrue(datasets.find(old.id).orElseThrow().routes);
		Assert.assertEquals("1,1 2,2 1,1 7:0:1", datasets.findTrip(old.id, 1).orElseThrow().route());
		Run r = new Run();
		r.datasetId = old.id;
		r.source = Source.local;
		r.branch = "fix";
		r.status = Status.FAILED;
		runs.insert(r);
		Assert.assertFalse(runs.find(r.id).orElseThrow().ownRoutes);
		runs.restart(r.id, Source.local, true, 2);
		Assert.assertTrue(runs.find(r.id).orElseThrow().ownRoutes);
	}

	/** TurnLanesBuilds copies one class file to the build: a nested class would stay behind */
	@Test
	public void runnerIsOneClass() {
		Assert.assertEquals(0, TurnLanesRunner.class.getDeclaredClasses().length);
	}

	/** a run that was given the routes: whether the build comes to the same roads by itself */
	@Test
	public void controlOfGivenRoutes() {
		List<Step> steps = List.of(new Step(1, 1, 1, 1, 1, 2, "n1", "{}"), new Step(2, 1, 1, 2, 2, 3, "n2", "{}"));
		String first = "{'in':1,'out':2,'node':'n1'}";
		List<RunStep> given = TurnLanesRunService.results(1, steps, answer("[" + first + ",{'in':2,'out':3,'node':'n2'}]"));
		List<RunStep> other = TurnLanesRunService.results(1, steps, answer("[" + first + ",{'in':2,'out':4,'node':'n2'}]"));
		List<RunStep> broken = TurnLanesRunService.results(1, steps,
				new Gson().fromJson("{'num':'1','error':'ArrayIndexOutOfBoundsException'}", JsonObject.class));
		Assert.assertNull(TurnLanesRunService.ownRouteDiffers(given, given));
		Assert.assertNull("it fails on either", TurnLanesRunService.ownRouteDiffers(broken, broken));
		Assert.assertEquals("Another route: 2 -> 4 at n2", TurnLanesRunService.ownRouteDiffers(given, other));
		Assert.assertEquals("Only the route of the dataset fails: ArrayIndexOutOfBoundsException",
				TurnLanesRunService.ownRouteDiffers(broken, given));
	}

	/** a control trip that went another way is marked, and is compared as the others are */
	@Test
	public void controlTripsAreOnlyMarked() {
		Dataset d = dataset(6, 1);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		Assert.assertEquals(new ControlPair(0, 0, 0, 0), service.create(a.id, b.id).control());
		for (Run r : List.of(a, b)) {
			runs.insertControl(r.id, new Control(1, null));
			runs.insertControl(r.id, new Control(2, "Another route: 1 -> 9"));
		}
		Assert.assertEquals("alike: not of the fix", new ControlPair(2, 1, 1, 0), service.open(a.id, b.id, null).control());
		runs.insertControl(a.id, new Control(3, null));
		runs.insertControl(b.id, new Control(3, "Another route: 2 -> 9"));
		runs.insertControl(b.id, new Control(4, "only B was asked"));
		Assert.assertEquals(new ControlPair(3, 1, 2, 1), service.open(a.id, b.id, null).control());
		Assert.assertEquals("in the differences all the same", List.of(1, 2, 3, 4, 5, 6), trips(service.diffs(a.id, b.id, null).get(0)));
		Run got = runService.getRun(b.id);
		Assert.assertEquals(List.of(4, 3, 0), List.of(got.controlled, got.ownDiffers, got.rerouted));
		List<RunTrip> marked = runService.trips(b.id, false, true, "control", true, 0, 10);
		Assert.assertEquals(List.of(4, 3, 2), marked.stream().map(RunTrip::num).toList());
		Assert.assertEquals("Another route: 2 -> 9", marked.get(1).control().differs());
		List<RunTrip> all = runService.trips(b.id, false, false, null, false, 0, 10);
		Assert.assertEquals(new Control(1, null), all.get(0).control());
		Assert.assertNull("not a control one", all.get(5).control());
		Assert.assertEquals("Another route: 2 -> 9", runService.trip(b.id, 3).control().differs());
		Assert.assertNull(runService.trip(b.id, 6).control());
		service.delete(a.id, b.id, null);
		runService.delete(b.id);
		Assert.assertEquals("they go with their run", 3, count("run_trip"));
	}

	/** a run keeps when it began, the time in the queue is not its own; driven again it begins anew */
	@Test
	public void startOfRun() {
		Dataset d = dataset(1, 1);
		Run r = new Run();
		r.datasetId = d.id;
		r.source = Source.night;
		r.branch = "b";
		r.created = 1;
		r.status = Status.QUEUED;
		runs.insert(r);
		Assert.assertNull(runs.find(r.id).orElseThrow().started);
		runs.setStatus(r.id, Status.RUNNING, null);
		Long started = runs.find(r.id).orElseThrow().started;
		Assert.assertTrue(started > 1);
		runs.setStatus(r.id, Status.DONE, null);
		Run done = runs.find(r.id).orElseThrow();
		Assert.assertEquals(started, done.started);
		Assert.assertTrue(done.updated >= started);
		List<Step> steps = datasets.findSteps(d.id, 1);
		runs.insertSteps(r.id, 1, List.of(new RunStep(r.id, steps.get(0).id(), null, null, false, null, null, null, false),
				new RunStep(r.id, steps.get(1).id(), null, null, false, null, null, "x", null)));
		Assert.assertEquals(Arrays.asList(false, null), runs.findSteps(r.id, 1).stream().map(RunStep::segmentStart).toList());
		jdbc.update("DELETE FROM run_step");
		runs.restart(r.id, Source.night, true, 2);
		Assert.assertNull(runs.find(r.id).orElseThrow().started);
	}

	@Test
	public void maxStepsOfDataset() {
		DatasetRequest req = new DatasetRequest();
		req.name = "x";
		req.obfFolder = tmp.getRoot().getPath();
		req.maxSteps = 0;
		refused(() -> gen.create(req));
		Dataset d = dataset(1, 1);
		jdbc.update("UPDATE dataset SET max_steps = 30 WHERE id = ?", d.id);
		Assert.assertEquals(Integer.valueOf(30), gen.getDataset(d.id).maxSteps);
	}

	/** a file of a revision before gets what is new, and keeps its rows */
	@Test
	public void schemaOfOlderRevisions() throws Exception {
		String schema = TurnLanesRepositoryConfiguration.SCHEMA;
		String v13 = schema.replaceAll("(?m)^  changed .*\n", "").replace("user_version = 14", "user_version = 13");
		String v12 = v13.replaceAll("(?m)^  carried .*\n", "").replace("user_version = 13", "user_version = 12");
		String v11 = v12.replaceAll("(?s)-- What no way of giving .*?CREATE INDEX dataset_check_step_idx [^\n]*\n", "")
				.replaceAll("(?m)^  exits_of .*\n^ +-- TurnLanesExits.*\n", "")
				.replace("user_version = 12", "user_version = 11");
		String v10 = v11.replaceAll("(?m)^  (nodes|instructions|segments|instructions_a|instructions_b|segments_a|segments_b) .*\n", "")
				.replaceAll("(?m)^  -- of the trips neither run lost.*\n", "").replace("user_version = 11", "user_version = 10");
		String v9 = v10.replaceAll("(?m)^  segment_start .*\n", "").replace("user_version = 10", "user_version = 9");
		String v8 = v9.replaceAll("(?m)^  max_steps .*\n", "").replaceAll("(?m)^  started .*\n", "")
				.replace("user_version = 9", "user_version = 8");
		String v7 = v8.replace("run_step", "run_result").replace("run_trip", "run_control")
				.replace("user_version = 8", "user_version = 7");
		String v6 = v7.replaceAll("(?s)CREATE TABLE run_control .*?;\n", "").replace("user_version = 7", "user_version = 6");
		String v5 = v6.replaceAll("(?m)^  route +TEXT, +-- .*\n", "").replaceAll("(?m)^  own_routes .*\n", "")
				.replace("user_version = 6", "user_version = 5");
		String v4 = v5.replaceAll("(?s)CREATE TABLE diff_step .*?;\n", "")
				.replaceAll("(?m)^CREATE INDEX diff_step_step_idx .*\n", "").replace("user_version = 5", "user_version = 4");
		String v3 = v4.replaceAll("(?m)^  updated +INTEGER, +-- .*\n", "")
				.replaceAll("(?m)^CREATE INDEX run_result_error_idx .*\n", "").replace("user_version = 4", "user_version = 3");
		for (String old : new String[] {v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13}) {
			DriverManagerDataSource ds = new DriverManagerDataSource("jdbc:sqlite:" + tmp.newFile());
			try (Connection c = ds.getConnection()) {
				ScriptUtils.executeSqlScript(c, new ByteArrayResource(old.getBytes(StandardCharsets.UTF_8)));
			}
			JdbcTemplate file = new JdbcTemplate(ds);
			file.update("INSERT INTO dataset(name, created, obf_folder, limit_trips, status) VALUES ('old', 1, '', 1, 'DONE')");
			file.update("INSERT INTO trip(dataset_id, num, created, start, end, obf) VALUES (1, 1, 1, '', '', 'x.obf')");
			file.update("INSERT INTO run(dataset_id, source, branch, created) VALUES (1, 'local', 'old', 1)");
			TurnLanesRepositoryConfiguration.initialize(ds);
			TurnLanesRepositoryConfiguration.initialize(ds);
			Dataset d = new TurnLanesDatasetRepository(file).findAll().get(0);
			Assert.assertEquals("old", d.name);
			Assert.assertFalse("its trips have no routes", d.routes);
			Assert.assertNull(d.updated);
			new TurnLanesDatasetRepository(file).setStatus(d.id, Status.DONE, null);
			Assert.assertNotNull(new TurnLanesDatasetRepository(file).findAll().get(0).updated);
			Assert.assertTrue("a run of before searched its routes", new TurnLanesRunRepository(file).findAll().get(0).ownRoutes);
			Assert.assertNull("not known", new TurnLanesRunRepository(file).findAll().get(0).started);
			Assert.assertNull(d.maxSteps);
			Assert.assertEquals("driven before segments were known", List.of(v11, v12, v13).contains(old) ? Integer.valueOf(0) : null,
					new TurnLanesRunRepository(file).findAll().get(0).segments);
			Assert.assertEquals(1, file.queryForObject("SELECT COUNT(*) FROM pragma_table_info('diff') WHERE name = 'carried'",
					Integer.class).intValue());
			Assert.assertEquals("the same indexes and tables as in a new file", objects(jdbc), objects(file));
		}
	}

	/** the trips with a difference of the assessments made before they were stored */
	@Test
	public void changedTripsOfRevision13() throws Exception {
		Dataset d = dataset(5, 2);
		Run a = run(d, "a", "TL", "+TL|C"), b = run(d, "b", "TL", "+TL|+C");
		service.create(a.id, b.id);
		Assert.assertEquals(5, service.list().get(0).changed);
		jdbc.update("ALTER TABLE assessment DROP COLUMN changed");
		jdbc.execute("PRAGMA user_version = 13");
		TurnLanesRepositoryConfiguration.initialize(jdbc.getDataSource());
		Assert.assertEquals(5, service.list().get(0).changed);
	}

	private static List<String> objects(JdbcTemplate file) {
		return file.queryForList("SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name", String.class);
	}

	private int count(String table) {
		return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
	}

	private static JsonObject answer(String steps) {
		return new Gson().fromJson("{'num':'1','steps':" + steps + ",'traceOk':true}", JsonObject.class);
	}

	private static void refused(Runnable r) {
		Assert.assertThrows(IllegalArgumentException.class, r::run);
	}

	private static void conflict(Runnable r) {
		Assert.assertThrows(IllegalStateException.class, r::run);
	}
}
