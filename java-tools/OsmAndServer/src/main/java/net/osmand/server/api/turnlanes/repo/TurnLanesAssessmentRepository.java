package net.osmand.server.api.turnlanes.repo;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.stereotype.Repository;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonRawValue;

import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Sql;

/** assessment and diff: a fix A -> B under one version of the rules, and where the two builds answer otherwise */
@Repository
public class TurnLanesAssessmentRepository {

	public enum Verdict {
		/** B is better */
		GREEN,
		/** not clear, or both are equally bad */
		YELLOW,
		/** B is worse */
		RED
	}

	public static class Assessment {
		public long runA;
		public long runB;
		public int rulesVer;
		/** the share of RED among GREEN and RED, null before the first of them */
		public Double estimation;
		/** null until decided; then its diffs are read-only */
		public Boolean approved;
		public String comment;
		public String author;
		public long created;
		public Long updated;
		/** not stored, for the list */
		public long datasetId;
		public String dataset;
		public String branchA;
		public String commitA;
		public String branchB;
		public String commitB;
		/** of the dataset */
		public int trips;
		/** of them the ones one of the builds drove otherwise or failed on: they are in no diff */
		public int rerouted;
		/** of the trips both drove as the dataset has them, counted when it is made: the steps, and of A and B the ones
		 * with an instruction and the segments of the route; segments null of a run before revision 10 */
		public int nodes;
		public int instructionsA;
		public int instructionsB;
		public Integer segmentsA;
		public Integer segmentsB;
		/** of the rerouted the ones A alone lost, lostB the ones B alone did: no estimate sees what the fix did there */
		public int lostA;
		public int lostB;
		public int diffs;
		/** trips with a diff, counted when its diffs are stored: they do not change */
		public int changed;
		/** the same, one counted as often as it has them */
		public int weight;
		public int t1;
		public int t2;
		public int t3;
		public int sampled;
		/** of the sample */
		public int labelled;
		public int green;
		public int yellow;
		public int red;
		/** when a diff of it was marked last */
		public Long marked;
		/** where the estimation puts the fix, see TurnLanesEstimate.Zone */
		public String zone;
	}

	public static class Diff {
		public long id;
		public long runA;
		public long runB;
		public int rulesVer;
		public long stepId;
		public String turnA;
		public String lanesA;
		public boolean muteA;
		public String turnB;
		public String lanesB;
		public boolean muteB;
		/** trips with this difference */
		public int weight;
		public double dist;
		public Double distA;
		public Double distB;
		public String type;
		/** JSON {"R1": true, ...} */
		@JsonRawValue
		public String rules;
		public String leaf;
		/** the probability it had to get into the sample, null out of it, 1 when its expect was known before */
		public Double prob;
		public Verdict verdict;
		/**
		 * The expect, the comment, the author and the time are of another pair, no person gave a verdict here. One made
		 * before revision 13 may have a verdict counted by the expect
		 */
		public boolean carried;
		public String expect;
		public String comment;
		public String author;
		public Long updated;
		/** not stored: where it is */
		public int tripNum;
		public int stepNum;
		public long inWay;
		public long outWay;
		public String node;
		/** all the steps it is at, in the order of the trips; stepId is one of them. Empty when not asked for */
		public List<DiffStep> steps = List.of();
		/** not stored: the checks of TurnLanesSuspect that say it looks like RED */
		public List<String> suspect = List.of();
		/** not stored: the different collisions at its steps, see loadCollisions; null and left out when not asked for */
		@JsonInclude(JsonInclude.Include.NON_NULL)
		public Integer strongA, softA, strongB, softB, dataCollisions;
	}

	/** a step two runs answer otherwise at */
	public record Change(long stepId, int tripNum, long inWay, long outWay, String node, String turnA, String lanesA,
	                     boolean muteA, String turnB, String lanesB, boolean muteB) {
	}

	/** a step a diff is at: the trip, and its number in the trip */
	public record DiffStep(long stepId, int trip, int step) {
	}

	/** a trip one of the runs did not drive as the dataset has it: the step it was left at, and why; null when it was not */
	public record LostTrip(int trip, int step, String errorA, String errorB) {
	}

	/** a step one of two runs had an instruction at after some stage, with the JSON of both, null when it had none */
	public record Traced(long stepId, int trip, int num, long inWay, long outWay, String node, String traceA,
	                     String traceB) {
	}

	/** what a person marked at a step on an earlier fix */
	public record Known(long stepId, String expect, String comment, String author, Long updated) {
	}

	private static final RowMapper<Assessment> ASSESSMENT = (rs, n) -> {
		Assessment a = new Assessment();
		a.runA = rs.getLong("run_a");
		a.runB = rs.getLong("run_b");
		a.rulesVer = rs.getInt("rules_ver");
		a.estimation = Sql.real(rs, "estimation");
		a.approved = Sql.bool(rs, "approved");
		a.comment = rs.getString("comment");
		a.author = rs.getString("author");
		a.created = rs.getLong("created");
		a.updated = Sql.bigint(rs, "updated");
		a.nodes = rs.getInt("nodes");
		a.instructionsA = rs.getInt("instructions_a");
		a.instructionsB = rs.getInt("instructions_b");
		a.segmentsA = Sql.integer(rs, "segments_a");
		a.segmentsB = Sql.integer(rs, "segments_b");
		a.datasetId = rs.getLong("dataset_id");
		a.dataset = rs.getString("dataset");
		a.branchA = rs.getString("branch_a");
		a.commitA = rs.getString("commit_a");
		a.branchB = rs.getString("branch_b");
		a.commitB = rs.getString("commit_b");
		a.trips = rs.getInt("trips");
		a.diffs = rs.getInt("diffs");
		a.changed = rs.getInt("changed");
		a.weight = rs.getInt("weight");
		a.t1 = rs.getInt("t1");
		a.t2 = rs.getInt("t2");
		a.t3 = rs.getInt("t3");
		a.sampled = rs.getInt("sampled");
		a.labelled = rs.getInt("labelled");
		a.green = rs.getInt("green");
		a.yellow = rs.getInt("yellow");
		a.red = rs.getInt("red");
		a.marked = Sql.bigint(rs, "marked");
		return a;
	};
	private static final RowMapper<Diff> DIFF = (rs, n) -> {
		Diff d = new Diff();
		d.id = rs.getLong("id");
		d.runA = rs.getLong("run_a");
		d.runB = rs.getLong("run_b");
		d.rulesVer = rs.getInt("rules_ver");
		d.stepId = rs.getLong("step_id");
		d.turnA = rs.getString("turn_a");
		d.lanesA = rs.getString("lanes_a");
		d.muteA = rs.getBoolean("mute_a");
		d.turnB = rs.getString("turn_b");
		d.lanesB = rs.getString("lanes_b");
		d.muteB = rs.getBoolean("mute_b");
		d.weight = rs.getInt("weight");
		d.dist = rs.getDouble("dist");
		d.distA = Sql.real(rs, "dist_a");
		d.distB = Sql.real(rs, "dist_b");
		d.type = rs.getString("type");
		d.rules = rs.getString("rules");
		d.leaf = rs.getString("class");
		d.prob = Sql.real(rs, "prob");
		String verdict = rs.getString("verdict");
		d.verdict = verdict == null ? null : Verdict.valueOf(verdict);
		d.carried = rs.getBoolean("carried");
		d.expect = rs.getString("expect");
		d.comment = rs.getString("comment");
		d.author = rs.getString("author");
		d.updated = Sql.bigint(rs, "updated");
		d.tripNum = rs.getInt("trip_num");
		d.stepNum = rs.getInt("num");
		d.inWay = rs.getLong("in_way");
		d.outWay = rs.getLong("out_way");
		d.node = rs.getString("node");
		return d;
	};
	private static final RowMapper<Change> CHANGE = (rs, n) -> new Change(rs.getLong("id"), rs.getInt("trip_num"),
			rs.getLong("in_way"), rs.getLong("out_way"), rs.getString("node"), rs.getString("turn_a"),
			rs.getString("lanes_a"), rs.getBoolean("mute_a"), rs.getString("turn_b"), rs.getString("lanes_b"),
			rs.getBoolean("mute_b"));

	private static final String SELECT = "SELECT s.*, a.dataset_id, d.name AS dataset, d.progress AS trips, a.branch AS branch_a, "
			+ "a.\"commit\" AS commit_a, b.branch AS branch_b, b.\"commit\" AS commit_b, x.* "
			+ "FROM assessment s JOIN run a ON a.id = s.run_a JOIN run b ON b.id = s.run_b "
			+ "JOIN dataset d ON d.id = a.dataset_id LEFT JOIN (SELECT run_a AS xa, run_b AS xb, rules_ver AS xv, "
			+ "COUNT(*) AS diffs, SUM(weight) AS weight, SUM(type = 'T1') AS t1, SUM(type = 'T2') AS t2, "
			+ "SUM(type = 'T3') AS t3, COUNT(prob) AS sampled, SUM(prob IS NOT NULL AND verdict IS NOT NULL) AS labelled, "
			+ "SUM(prob IS NOT NULL AND verdict IS 'GREEN') AS green, SUM(prob IS NOT NULL AND verdict IS 'YELLOW') AS "
			+ "yellow, SUM(prob IS NOT NULL AND verdict IS 'RED') AS red, MAX(CASE WHEN carried = 0 THEN updated END) AS marked "
			+ "FROM diff GROUP BY run_a, run_b, rules_ver) x ON x.xa = s.run_a AND x.xb = s.run_b AND x.xv = s.rules_ver ";
	private static final String SELECT_DIFF = "SELECT f.*, t.trip_num, t.num, t.in_way, t.out_way, t.node "
			+ "FROM diff f JOIN step t ON t.id = f.step_id ";

	private final JdbcTemplate jdbc;

	public TurnLanesAssessmentRepository(@Qualifier("turnLanesJdbcTemplate") JdbcTemplate jdbc) {
		this.jdbc = jdbc;
	}

	// ---------------------------------------------------------------- assessment

	public List<Assessment> findAll() {
		return withLost(jdbc.query(SELECT + "ORDER BY s.created DESC", ASSESSMENT));
	}

	public Optional<Assessment> find(long runA, long runB, int rulesVer) {
		return withLost(jdbc.query(SELECT + "WHERE s.run_a = ? AND s.run_b = ? AND s.rules_ver = ?", ASSESSMENT, runA, runB,
				rulesVer)).stream().findFirst();
	}

	/** of the pair, under the newest rules it was assessed with */
	public Optional<Assessment> findLast(long runA, long runB) {
		return withLost(jdbc.query(SELECT + "WHERE s.run_a = ? AND s.run_b = ? ORDER BY s.rules_ver DESC LIMIT 1", ASSESSMENT,
				runA, runB)).stream().findFirst();
	}

	private List<Assessment> withLost(List<Assessment> list) {
		Map<Long, Set<Integer>> lost = new HashMap<>();
		for (Assessment s : list) {
			Set<Integer> a = lost.computeIfAbsent(s.runA, this::findLostTrips), b = lost.computeIfAbsent(s.runB,
					this::findLostTrips);
			int both = (int) a.stream().filter(b::contains).count();
			s.lostA = a.size() - both;
			s.lostB = b.size() - both;
			s.rerouted = s.lostA + s.lostB + both;
		}
		return list;
	}

	private Set<Integer> findLostTrips(long run) {
		return new HashSet<>(jdbc.queryForList("SELECT DISTINCT t.trip_num FROM run_step x JOIN step t ON t.id = x.step_id "
				+ "WHERE x.run_id = ? AND x.error IS NOT NULL", Integer.class, run));
	}

	public void insert(Assessment a) {
		jdbc.update("INSERT INTO assessment(run_a, run_b, rules_ver, created, nodes, instructions_a, instructions_b, "
				+ "segments_a, segments_b) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", a.runA, a.runB, a.rulesVer, a.created, a.nodes,
				a.instructionsA, a.instructionsB, a.segmentsA, a.segmentsB);
	}

	/**
	 * Of the trips neither run lost: the steps, the ones with an instruction of A and of B, the segments of A and of B.
	 * Parameters :a and :b, the runs; a second or two for a dataset of 20K trips.
	 */
	public static final String PAIR_COUNTS = "WITH lost AS (SELECT DISTINCT e.trip_num FROM run_step x JOIN step e ON "
			+ "e.id = x.step_id WHERE x.run_id IN (:a, :b) AND x.error IS NOT NULL), "
			+ "a AS (SELECT t.trip_num, COUNT(*) AS n, COUNT(x.turn) AS i, SUM(x.segment_start) AS s FROM run_step x "
			+ "JOIN step t ON t.id = x.step_id WHERE x.run_id = :a GROUP BY t.trip_num), "
			+ "b AS (SELECT t.trip_num, COUNT(x.turn) AS i, SUM(x.segment_start) AS s FROM run_step x "
			+ "JOIN step t ON t.id = x.step_id WHERE x.run_id = :b GROUP BY t.trip_num) "
			+ "SELECT COALESCE(SUM(a.n), 0) AS nodes, COALESCE(SUM(a.i), 0) AS instructions_a, COALESCE(SUM(b.i), 0) AS "
			+ "instructions_b, SUM(a.s) AS segments_a, SUM(b.s) AS segments_b FROM a "
			+ "JOIN b ON b.trip_num = a.trip_num WHERE a.trip_num NOT IN (SELECT trip_num FROM lost)";

	/** sets the counts of PAIR_COUNTS of a pair not stored yet */
	public void count(Assessment a) {
		new NamedParameterJdbcTemplate(jdbc).query(PAIR_COUNTS, Map.of("a", a.runA, "b", a.runB), rs -> {
			a.nodes = rs.getInt("nodes");
			a.instructionsA = rs.getInt("instructions_a");
			a.instructionsB = rs.getInt("instructions_b");
			a.segmentsA = Sql.integer(rs, "segments_a");
			a.segmentsB = Sql.integer(rs, "segments_b");
		});
	}

	/** sets the trips with a diff of every assessment: seconds for tens of thousands of diffs */
	public static final String COUNT_CHANGED = "UPDATE assessment SET changed = (SELECT COUNT(DISTINCT t.trip_num) FROM diff f "
			+ "JOIN diff_step y ON y.diff_id = f.id JOIN step t ON t.id = y.step_id WHERE f.run_a = assessment.run_a "
			+ "AND f.run_b = assessment.run_b AND f.rules_ver = assessment.rules_ver)";

	/** the same of one, after its diffs and their steps are stored */
	public void countChanged(Assessment a) {
		jdbc.update(COUNT_CHANGED + " WHERE run_a = ? AND run_b = ? AND rules_ver = ?", a.runA, a.runB, a.rulesVer);
	}

	public void setEstimation(Assessment a, Double estimation) {
		jdbc.update("UPDATE assessment SET estimation = ? WHERE run_a = ? AND run_b = ? AND rules_ver = ?", estimation,
				a.runA, a.runB, a.rulesVer);
	}

	public void setDecision(Assessment a) {
		jdbc.update("UPDATE assessment SET approved = ?, comment = ?, author = ?, updated = ? "
				+ "WHERE run_a = ? AND run_b = ? AND rules_ver = ?", a.approved, a.comment, a.author, a.updated, a.runA,
				a.runB, a.rulesVer);
	}

	/** with its diffs and what people marked on them */
	public void delete(Assessment a) {
		jdbc.update("DELETE FROM diff WHERE run_a = ? AND run_b = ? AND rules_ver = ?", a.runA, a.runB, a.rulesVer);
		jdbc.update("DELETE FROM assessment WHERE run_a = ? AND run_b = ? AND rules_ver = ?", a.runA, a.runB, a.rulesVer);
	}

	// ---------------------------------------------------------------- the two runs

	/** trips one of the runs routed otherwise, or did not route */
	private static final String REROUTED = "(SELECT t.trip_num FROM run_step x JOIN step t ON t.id = x.step_id "
			+ "WHERE x.run_id IN (?, ?) AND x.error IS NOT NULL)";

	public List<LostTrip> findLost(long runA, long runB) {
		return jdbc.query("SELECT t.trip_num, MIN(t.num) AS num, MAX(CASE WHEN x.run_id = ? THEN x.error END) AS error_a, "
				+ "MAX(CASE WHEN x.run_id = ? THEN x.error END) AS error_b FROM run_step x JOIN step t ON t.id = x.step_id "
				+ "WHERE x.run_id IN (?, ?) AND x.error IS NOT NULL GROUP BY t.trip_num ORDER BY t.trip_num",
				(rs, n) -> new LostTrip(rs.getInt("trip_num"), rs.getInt("num"), rs.getString("error_a"),
						rs.getString("error_b")), runA, runB, runA, runB);
	}

	/** the steps two runs answer otherwise at, without the trips one of them routed otherwise */
	public List<Change> findChanges(long runA, long runB) {
		return jdbc.query("SELECT s.id, s.trip_num, s.in_way, s.out_way, s.node, a.turn AS turn_a, a.lanes AS lanes_a, "
				+ "a.mute AS mute_a, b.turn AS turn_b, b.lanes AS lanes_b, b.mute AS mute_b "
				+ "FROM run_step a JOIN run_step b ON b.run_id = ? AND b.step_id = a.step_id "
				+ "JOIN step s ON s.id = a.step_id "
				+ "WHERE a.run_id = ? AND (a.turn IS NOT b.turn OR a.lanes IS NOT b.lanes OR a.mute <> b.mute) "
				+ "AND s.trip_num NOT IN " + REROUTED + " ORDER BY s.id", CHANGE, runB, runA, runA, runB);
	}

	/**
	 * What was marked on the steps of a dataset on any fix, the latest last. What was marked on the versions before it,
	 * on older maps, comes first, and only where the same trip has the same roads at the same place.
	 */
	public List<Known> findKnown(long datasetId) {
		return jdbc.query("WITH RECURSIVE older(id) AS (SELECT version_of FROM dataset WHERE id = ?1 UNION "
				+ "SELECT d.version_of FROM dataset d JOIN older o ON d.id = o.id), "
				+ "marked AS (SELECT s.*, f.id AS diff_id, f.expect, f.comment, f.author, f.updated FROM diff f "
				+ "JOIN step s ON s.id = f.step_id WHERE f.expect IS NOT NULL) "
				+ "SELECT id AS step_id, expect, comment, author, updated, diff_id, 1 AS own FROM marked WHERE dataset_id = ?1 "
				+ "UNION ALL SELECT n.id, m.expect, m.comment, m.author, m.updated, m.diff_id, 0 FROM marked m "
				+ "CROSS JOIN step n ON n.in_way = m.in_way AND n.node = m.node AND n.out_way = m.out_way AND n.dataset_id = ?1 "
				+ "JOIN trip a ON a.dataset_id = m.dataset_id AND a.num = m.trip_num "
				+ "JOIN trip b ON b.dataset_id = n.dataset_id AND b.num = n.trip_num AND b.\"start\" = a.\"start\" AND b.\"end\" = a.\"end\" "
				+ "WHERE m.dataset_id IN (SELECT id FROM older) AND json_extract(n.context, '$.in') = json_extract(m.context, '$.in') "
				+ "AND json_extract(n.context, '$.out') = json_extract(m.context, '$.out') "
				+ "AND json_extract(n.context, '$.attached') = json_extract(m.context, '$.attached') "
				+ "ORDER BY own, updated, diff_id", (rs, n) -> new Known(rs.getLong("step_id"), rs.getString("expect"),
				rs.getString("comment"), rs.getString("author"), Sql.bigint(rs, "updated")), datasetId);
	}

	/** the steps of the trips with a diff that either run has a trace of, in the order of the trips: seconds */
	public List<Traced> findTraced(Assessment a) {
		return jdbc.query("SELECT s.id, s.trip_num, s.num, s.in_way, s.out_way, s.node, a.trace AS trace_a, b.trace AS trace_b "
				+ "FROM step s LEFT JOIN run_step a ON a.run_id = ? AND a.step_id = s.id "
				+ "LEFT JOIN run_step b ON b.run_id = ? AND b.step_id = s.id WHERE s.dataset_id = ? AND s.trip_num IN "
				+ "(SELECT t.trip_num FROM diff f JOIN diff_step y ON y.diff_id = f.id JOIN step t ON t.id = y.step_id "
				+ "WHERE f.run_a = ? AND f.run_b = ? AND f.rules_ver = ?) AND (a.trace IS NOT NULL OR b.trace IS NOT NULL) "
				+ "ORDER BY s.trip_num, s.num", (rs, n) -> new Traced(rs.getLong("id"), rs.getInt("trip_num"), rs.getInt("num"),
				rs.getLong("in_way"), rs.getLong("out_way"), rs.getString("node"), rs.getString("trace_a"),
				rs.getString("trace_b")), a.runA, a.runB, a.datasetId, a.runA, a.runB, a.rulesVer);
	}

	// ---------------------------------------------------------------- diff

	public List<Diff> findDiffs(Assessment a) {
		return jdbc.query(SELECT_DIFF + "WHERE f.run_a = ? AND f.run_b = ? AND f.rules_ver = ? ORDER BY f.id", DIFF,
				a.runA, a.runB, a.rulesVer);
	}

	public Optional<Diff> findDiff(long id) {
		return jdbc.query(SELECT_DIFF + "WHERE f.id = ?", DIFF, id).stream().findFirst();
	}

	private static final String SELECT_STEPS = "SELECT x.diff_id, s.id, s.trip_num, s.num FROM diff f "
			+ "JOIN diff_step x ON x.diff_id = f.id JOIN step s ON s.id = x.step_id WHERE ";

	/** sets the steps of the diffs of an assessment */
	public void loadSteps(Assessment a, List<Diff> diffs) {
		Map<Long, List<DiffStep>> steps = new HashMap<>();
		jdbc.query(SELECT_STEPS + "f.run_a = ? AND f.run_b = ? AND f.rules_ver = ? ORDER BY s.trip_num, s.num",
				rs -> {
					steps.computeIfAbsent(rs.getLong("diff_id"), k -> new ArrayList<>()).add(step(rs));
				}, a.runA, a.runB, a.rulesVer);
		diffs.forEach(d -> d.steps = steps.getOrDefault(d.id, List.of()));
	}

	private static final String SELECT_COLLISIONS = "FROM diff f JOIN diff_step x ON x.diff_id = f.id ";
	private static final String OF_ASSESSMENT = "WHERE f.run_a = ? AND f.run_b = ? AND f.rules_ver = ? ";
	/** one is a code at a lane, however many trips have it */
	private static final String COUNT_COLLISIONS = "COUNT(DISTINCT k.code || ' ' || COALESCE(k.lane, '')) AS n ";

	/** sets the numbers of collisions of the diffs of an assessment: of the answers of A, of B, and of the data */
	public void loadCollisions(Assessment a, List<Diff> diffs) {
		Map<Long, Diff> byId = new HashMap<>();
		for (Diff d : diffs) {
			d.strongA = d.softA = d.strongB = d.softB = d.dataCollisions = 0;
			byId.put(d.id, d);
		}
		jdbc.query("SELECT f.id, k.run_id, k.level, " + COUNT_COLLISIONS + SELECT_COLLISIONS + "JOIN run_check k ON "
				+ "k.step_id = x.step_id AND k.run_id IN (f.run_a, f.run_b) " + OF_ASSESSMENT + "GROUP BY f.id, k.run_id, k.level",
				rs -> {
					Diff d = byId.get(rs.getLong("id"));
					boolean strong = "PROOF".equals(rs.getString("level"));
					int n = rs.getInt("n");
					if (rs.getLong("run_id") == a.runA) {
						d.strongA = strong ? n : d.strongA;
						d.softA = strong ? d.softA : n;
					} else {
						d.strongB = strong ? n : d.strongB;
						d.softB = strong ? d.softB : n;
					}
				}, a.runA, a.runB, a.rulesVer);
		jdbc.query("SELECT f.id, " + COUNT_COLLISIONS + SELECT_COLLISIONS + "JOIN dataset_check k ON k.step_id = x.step_id "
				+ OF_ASSESSMENT + "GROUP BY f.id", rs -> {
					byId.get(rs.getLong("id")).dataCollisions = rs.getInt("n");
				}, a.runA, a.runB, a.rulesVer);
	}

	public List<DiffStep> findSteps(long diffId) {
		return jdbc.query(SELECT_STEPS + "f.id = ? ORDER BY s.trip_num, s.num", (rs, n) -> step(rs), diffId);
	}

	private static DiffStep step(ResultSet rs) throws SQLException {
		return new DiffStep(rs.getLong("id"), rs.getInt("trip_num"), rs.getInt("num"));
	}

	/** with their steps */
	public void insertDiffs(List<Diff> diffs) {
		jdbc.batchUpdate("INSERT INTO diff(run_a, run_b, rules_ver, step_id, turn_a, lanes_a, mute_a, turn_b, lanes_b, "
				+ "mute_b, weight, dist, dist_a, dist_b, type, rules, class, prob, verdict, carried, expect, comment, "
				+ "author, updated) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", diffs, 500,
				(ps, d) -> Sql.set(ps, d.runA, d.runB, d.rulesVer, d.stepId, d.turnA, d.lanesA, d.muteA, d.turnB,
						d.lanesB, d.muteB, d.weight, d.dist, d.distA, d.distB, d.type, d.rules, d.leaf, d.prob,
						d.verdict == null ? null : d.verdict.name(), d.carried, d.expect, d.comment, d.author,
						d.updated));
		for (Diff d : diffs) {
			jdbc.batchUpdate("INSERT INTO diff_step(diff_id, step_id) SELECT id, ? FROM diff WHERE run_a = ? AND run_b = ? "
					+ "AND step_id = ? AND rules_ver = ?", d.steps, 500, (ps, s) -> Sql.set(ps, s.stepId(), d.runA, d.runB,
					d.stepId, d.rulesVer));
		}
	}

	/** the assessments with a diff of a file older than diff_step, see insertSteps */
	public List<Assessment> findWithoutSteps() {
		return jdbc.query(SELECT + "WHERE EXISTS (SELECT 1 FROM diff f WHERE f.run_a = s.run_a AND f.run_b = s.run_b "
				+ "AND f.rules_ver = s.rules_ver AND NOT EXISTS (SELECT 1 FROM diff_step y WHERE y.diff_id = f.id))",
				ASSESSMENT);
	}

	/** of diffs that are stored without their steps */
	public void insertSteps(List<Diff> diffs) {
		for (Diff d : diffs) {
			jdbc.batchUpdate("INSERT OR IGNORE INTO diff_step(diff_id, step_id) VALUES (?, ?)", d.steps, 500,
					(ps, s) -> Sql.set(ps, d.id, s.stepId()));
		}
	}

	public void setProbs(List<Diff> diffs) {
		jdbc.batchUpdate("UPDATE diff SET prob = ? WHERE id = ?", diffs, 500, (ps, d) -> Sql.set(ps, d.prob, d.id));
	}

	public void setLabel(Diff d) {
		jdbc.update("UPDATE diff SET verdict = ?, carried = ?, expect = ?, dist_a = ?, dist_b = ?, comment = ?, author = ?, "
				+ "updated = ? WHERE id = ?", d.verdict == null ? null : d.verdict.name(), d.carried, d.expect, d.distA,
				d.distB, d.comment, d.author, d.updated, d.id);
	}
}
