package net.osmand.server.api.turnlanes.repo;

import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.stereotype.Repository;

import com.fasterxml.jackson.annotation.JsonRawValue;

import net.osmand.server.api.turnlanes.TurnLanesBaseService;
import net.osmand.server.api.turnlanes.TurnLanesCollisions;
import net.osmand.server.api.turnlanes.TurnLanesCollisions.Collision;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Sql;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;

/** run, run_step, run_trip, run_check and dataset_check: a dataset driven by one build, what is wrong in it */
@Repository
public class TurnLanesRunRepository {

	public static class Run {
		public enum Source {
			/** this server's own code */
			server,
			/** a night build of OsmAndMapCreator */
			night,
			/** a build made here, in the builds folder */
			local
		}

		public long id;
		public long datasetId;
		public Source source;
		/** for night and local the name of the build */
		public String branch;
		/** "" when not known */
		public String commit = "";
		public Status status;
		/** trips driven */
		public int progress;
		public String error;
		public long created;
		/** when it began to run, null before or when made before revision 9 */
		public Long started;
		/** the last change of status */
		public Long updated;
		/** the build searched the routes itself, else it was given the ones of the dataset */
		public boolean ownRoutes;
		/** counted as it drives: the steps, the ones with an instruction, the segments its route began; segments null of a run before revision 10 */
		public int nodes;
		public int instructions;
		public Integer segments;
		/** the different places, road in and node, of its steps: nodes / places is how often a trip comes to one; 0 till its end */
		public int places;
		/** its collisions of level PROOF and LEAD, and the places they are at; null when it is not checked */
		public Integer strong;
		public Integer soft;
		public Integer collided;
		/** not stored: the ones of the data of its dataset */
		public Integer dataCollisions;
		public Integer dataCollided;
		/** not stored: the trips it was given a route of and drove on its own one too, and how many of them went another way */
		public int controlled;
		public int ownDiffers;
		/** not stored: its dataset, the trips to drive, the ones it drove otherwise, how many assessments use it */
		public String dataset;
		public int trips;
		public int rerouted;
		public int assessments;
		/** not stored: what is going on before the first trip, e.g. the build being downloaded */
		public String phase;
	}

	/**
	 * a step after a run: what the build said there, turn null when it drove it silently; segmentStart: whether a
	 * segment of the build's route begins here, the only place it can say something, null with an error or of a run
	 * before revision 10
	 */
	public record RunStep(long runId, long stepId, String turn, String lanes, boolean mute, Integer distTo,
	                        @JsonRawValue String trace, String error, Boolean segmentStart) {
	}

	/** a trip as one run drove it; control: null when it was not a control one */
	public record RunTrip(int num, String start, String end, String obf, int steps, int instructions, String error,
	                      Control control) {
	}

	/** a collision at a step; level, stage, other: of the answers only */
	public record Check(String code, Integer lane, String level, String stage, Long other) {
	}

	/** the collisions of a kind by code and level: rows, and the places (road in, node) they are at */
	public record CheckCount(String code, String level, int rows, int places) {
	}

	/** rows of CheckGroup: all of the run or of its dataset, the ones the filters leave, and the collisions in these */
	public record CheckRows(int total, int filtered, int collisions) {
	}

	/** a trip with the collision of a group, and the step it is at */
	public record CheckTrip(int trip, int step) {
	}

	/**
	 * The same collision of one place and road out, how many trips have it, one of them to look at: its step, the
	 * answer there and for CROSSING the step and the answer of the other route.
	 */
	public record CheckGroup(String code, Integer lane, String level, String stage, long inWay, String node, long outWay,
	                         int trips, long stepId, int tripNum, int stepNum, boolean leftSide, String tag, String answer,
	                         Long other, Integer otherTrip, Integer otherStep, String otherAnswer) {
	}

	/** a trip driven on the build's own route too; differs: where that one leaves the trip, null when it does not */
	public record Control(int trip, String differs) {
	}

	/** the trips two runs both controlled: on how many A, B went another way by itself, and the two not alike */
	public record ControlPair(int trips, int a, int b, int unlike) {
	}

	private static final RowMapper<Run> RUN = (rs, n) -> {
		Run r = new Run();
		r.id = rs.getLong("id");
		r.datasetId = rs.getLong("dataset_id");
		r.source = Run.Source.valueOf(rs.getString("source"));
		r.branch = rs.getString("branch");
		r.commit = rs.getString("commit");
		r.status = Status.valueOf(rs.getString("status"));
		r.progress = rs.getInt("progress");
		r.error = rs.getString("error");
		r.created = rs.getLong("created");
		r.started = Sql.bigint(rs, "started");
		r.dataset = rs.getString("dataset");
		r.updated = Sql.bigint(rs, "updated");
		r.ownRoutes = rs.getBoolean("own_routes");
		r.nodes = rs.getInt("nodes");
		r.instructions = rs.getInt("instructions");
		r.segments = Sql.integer(rs, "segments");
		r.places = rs.getInt("places");
		r.strong = Sql.integer(rs, "strong");
		r.soft = Sql.integer(rs, "soft");
		r.collided = Sql.integer(rs, "collided");
		r.dataCollisions = Sql.integer(rs, "data_collisions");
		r.dataCollided = Sql.integer(rs, "data_collided");
		r.trips = rs.getInt("trips");
		r.controlled = rs.getInt("controlled");
		r.ownDiffers = rs.getInt("own_differs");
		r.rerouted = rs.getInt("rerouted");
		r.assessments = rs.getInt("assessments");
		return r;
	};
	private static final RowMapper<RunStep> RUN_STEP = (rs, n) -> new RunStep(rs.getLong("run_id"),
			rs.getLong("step_id"), rs.getString("turn"), rs.getString("lanes"), rs.getBoolean("mute"),
			Sql.integer(rs, "dist_to"), rs.getString("trace"), rs.getString("error"), Sql.bool(rs, "segment_start"));
	private static final RowMapper<RunTrip> RUN_TRIP = (rs, n) -> new RunTrip(rs.getInt("num"), rs.getString("start"),
			rs.getString("end"), rs.getString("obf"), rs.getInt("steps"), rs.getInt("instructions"), rs.getString("error"),
			rs.getBoolean("controlled") ? new Control(rs.getInt("num"), rs.getString("differs")) : null);

	private static final String SELECT = "SELECT r.*, d.name AS dataset, d.progress AS trips, "
			+ "d.collisions AS data_collisions, d.collided AS data_collided, (SELECT COUNT(*) "
			+ "FROM assessment a WHERE a.run_a = r.id OR a.run_b = r.id) AS assessments, "
			+ "(SELECT COUNT(*) FROM run_step x WHERE x.run_id = r.id AND x.error IS NOT NULL) AS rerouted, "
			+ "(SELECT COUNT(*) FROM run_trip c WHERE c.run_id = r.id) AS controlled, "
			+ "(SELECT COUNT(c.differs) FROM run_trip c WHERE c.run_id = r.id) AS own_differs "
			+ "FROM run r JOIN dataset d ON d.id = r.dataset_id ";

	private static final String PLACES = "COUNT(DISTINCT s.in_way || ' ' || s.node)";
	/** of every run, or with a WHERE of some; after the ones of the datasets, a run that drove all the steps has the same */
	public static final String COUNT_PLACES = "UPDATE run SET places = (SELECT CASE WHEN d.nodes = run.nodes THEN d.places "
			+ "ELSE (SELECT " + PLACES + " FROM run_step x JOIN step s ON s.id = x.step_id WHERE x.run_id = run.id) END "
			+ "FROM dataset d WHERE d.id = run.dataset_id)";
	public static final String COUNT_COLLISIONS = "UPDATE run SET (strong, soft, collided) = (SELECT "
			+ "COUNT(CASE WHEN k.level = 'PROOF' THEN 1 END), COUNT(CASE WHEN k.level = 'LEAD' THEN 1 END), " + PLACES
			+ " FROM run_check k JOIN step s ON s.id = k.step_id WHERE k.run_id = run.id)";
	public static final String COUNT_DATA_COLLISIONS = "UPDATE dataset SET (collisions, collided) = (SELECT COUNT(*), " + PLACES
			+ " FROM dataset_check k JOIN step s ON s.id = k.step_id WHERE k.dataset_id = dataset.id)";

	private final JdbcTemplate jdbc;

	public TurnLanesRunRepository(@Qualifier("turnLanesJdbcTemplate") JdbcTemplate jdbc) {
		this.jdbc = jdbc;
	}

	public List<Run> findAll() {
		return jdbc.query(SELECT + "ORDER BY r.created DESC, r.id DESC", RUN);
	}

	public List<Run> findByDataset(long datasetId) {
		return jdbc.query(SELECT + "WHERE r.dataset_id = ? ORDER BY r.created DESC, r.id DESC", RUN, datasetId);
	}

	public Optional<Run> find(long id) {
		return jdbc.query(SELECT + "WHERE r.id = ?", RUN, id).stream().findFirst();
	}

	public Optional<Run> find(long datasetId, String branch, String commit) {
		return jdbc.query(SELECT + "WHERE r.dataset_id = ? AND r.branch = ? AND r.\"commit\" = ?", RUN, datasetId, branch,
				commit).stream().findFirst();
	}

	public void insert(Run r) {
		GeneratedKeyHolder key = new GeneratedKeyHolder();
		jdbc.update(c -> {
			PreparedStatement ps = c.prepareStatement("INSERT INTO run(dataset_id, source, branch, \"commit\", status, "
					+ "created, updated, own_routes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)", Statement.RETURN_GENERATED_KEYS);
			Sql.set(ps, r.datasetId, r.source.name(), r.branch, r.commit, r.status.name(), r.created, r.created,
					r.ownRoutes);
			return ps;
		}, key);
		r.id = Objects.requireNonNull(key.getKey()).longValue();
	}

	/** a run that has no results yet, to be driven from the start */
	public void restart(long id, Run.Source source, boolean ownRoutes, long created) {
		jdbc.update("UPDATE run SET source = ?, own_routes = ?, status = ?, progress = 0, error = NULL, "
				+ "created = ?, started = NULL, updated = ?, nodes = 0, instructions = 0, segments = 0, "
				+ "places = 0, strong = NULL, soft = NULL, collided = NULL WHERE id = ?", source.name(), ownRoutes, Status.QUEUED.name(), created, created, id);
	}

	public void setStatus(long id, Status status, String error) {
		long now = System.currentTimeMillis();
		jdbc.update("UPDATE run SET status = ?, error = ?, updated = ?, started = CASE WHEN ? THEN ? ELSE started END "
				+ "WHERE id = ?", status.name(), error, now, status == Status.RUNNING, now, id);
	}

	/** its results go with it; refused by the database while there is an assessment */
	public boolean delete(long id) {
		return jdbc.update("DELETE FROM run WHERE id = ?", id) > 0;
	}

	public boolean hasSteps(long id) {
		return Boolean.TRUE.equals(jdbc.queryForObject("SELECT EXISTS(SELECT 1 FROM run_step WHERE run_id = ?)",
				Boolean.class, id));
	}

	/** what a run said on one trip */
	public void insertSteps(long runId, int progress, List<RunStep> results) {
		jdbc.batchUpdate("INSERT INTO run_step(run_id, step_id, turn, lanes, mute, dist_to, trace, error, "
				+ "segment_start) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", results, 500, (ps, r) -> Sql.set(ps, r.runId(),
				r.stepId(), r.turn(), r.lanes(), r.mute(), r.distTo(), r.trace(), r.error(), r.segmentStart()));
		jdbc.update("UPDATE run SET progress = ?, nodes = nodes + ?, instructions = instructions + ?, segments = segments + ? "
				+ "WHERE id = ?", progress, results.size(), results.stream().filter(r -> r.turn() != null).count(),
				results.stream().filter(r -> Boolean.TRUE.equals(r.segmentStart())).count(), runId);
	}

	/** the ones of the answers to run_check, the ones of the data to dataset_check */
	public void insertChecks(long runId, long datasetId, List<Collision> found) {
		jdbc.batchUpdate("INSERT INTO run_check(run_id, step_id, code, lane, level, stage, other) VALUES (?, ?, ?, ?, ?, ?, ?)",
				found.stream().filter(c -> !TurnLanesCollisions.isData(c.code())).toList(), 500, (ps, c) -> Sql.set(ps,
						runId, c.stepId(), c.code().name(), c.lane(), c.level() == null ? null : c.level().name(),
						c.stage(), c.other()));
		jdbc.batchUpdate("INSERT INTO dataset_check(dataset_id, step_id, code, lane) VALUES (?, ?, ?, ?)",
				found.stream().filter(c -> TurnLanesCollisions.isData(c.code())).toList(), 500, (ps, c) -> Sql.set(ps,
						datasetId, c.stepId(), c.code().name(), c.lane()));
	}

	/** not checked after it */
	public void deleteChecks(long runId) {
		jdbc.update("DELETE FROM run_check WHERE run_id = ?", runId);
		jdbc.update("UPDATE run SET strong = NULL, soft = NULL, collided = NULL WHERE id = ?", runId);
	}

	public void countPlaces(long runId) {
		jdbc.update(COUNT_PLACES + " WHERE id = ?", runId);
	}

	/** when all the trips are checked; data: the ones of its dataset too */
	public void countCollisions(long runId, long datasetId, boolean data) {
		jdbc.update(COUNT_COLLISIONS + " WHERE id = ?", runId);
		if (data) {
			jdbc.update(COUNT_DATA_COLLISIONS + " WHERE id = ?", datasetId);
		}
	}

	public List<Check> findChecks(long runId, long stepId) {
		return jdbc.query("SELECT * FROM run_check WHERE run_id = ? AND step_id = ? ORDER BY code, lane", (rs, n) ->
				new Check(rs.getString("code"), Sql.integer(rs, "lane"), rs.getString("level"), rs.getString("stage"),
						Sql.bigint(rs, "other")), runId, stepId);
	}

	public List<Check> findDatasetChecks(long stepId) {
		return jdbc.query("SELECT * FROM dataset_check WHERE step_id = ? ORDER BY code, lane", (rs, n) ->
				new Check(rs.getString("code"), Sql.integer(rs, "lane"), null, null, null), stepId);
	}

	/** of the answers of the run, data: of its dataset */
	public List<CheckCount> countChecks(long runId, long datasetId, boolean data) {
		return jdbc.query("SELECT k.code, " + (data ? "NULL AS level" : "k.level") + ", COUNT(*) AS n, "
				+ "COUNT(DISTINCT s.in_way || ' ' || s.node) AS places FROM " + (data ? "dataset_check k" : "run_check k")
				+ " JOIN step s ON s.id = k.step_id WHERE " + (data ? "k.dataset_id = ?" : "k.run_id = ?")
				+ " GROUP BY 1, 2 ORDER BY 1, 2", (rs, n) -> new CheckCount(rs.getString("code"), rs.getString("level"),
				rs.getInt("n"), rs.getInt("places")), data ? datasetId : runId);
	}

	/**
	 * The collisions by place and road out, the ones of most trips first; of the answers of the run, data: of its
	 * dataset. code, level, stage, leftSide: only these when not null. The answers shown are of the run.
	 */
	public List<CheckGroup> findCheckGroups(long runId, long datasetId, boolean data, String code, String level,
	                                        String stage, Boolean leftSide, int offset, int limit) {
		List<Object> args = new java.util.ArrayList<>();
		String groups = checkGroups(runId, datasetId, data, code, level, stage, leftSide, args);
		args.add(runId);
		args.add(runId);
		args.add(limit);
		args.add(offset);
		return jdbc.query("SELECT g.*, s.trip_num, s.num, json_extract(s.context, '$.in.\"turn:lanes\"') AS tag, "
				+ "a.turn, a.lanes, a.mute, o.trip_num AS other_trip, o.num AS other_num, b.turn AS b_turn, "
				+ "b.lanes AS b_lanes, b.mute AS b_mute FROM (" + groups + ") g JOIN step s ON s.id = g.step_id "
				+ "LEFT JOIN run_step a ON a.run_id = ? AND a.step_id = g.step_id LEFT JOIN step o ON o.id = g.other "
				+ "LEFT JOIN run_step b ON b.run_id = ? AND b.step_id = g.other ORDER BY g.trips DESC, g.step_id "
				+ "LIMIT ? OFFSET ?", (rs, n) -> new CheckGroup(rs.getString("code"), Sql.integer(rs, "lane"),
				rs.getString("level"), rs.getString("stage"), rs.getLong("in_way"), rs.getString("node"),
				rs.getLong("out_way"), rs.getInt("trips"), rs.getLong("step_id"), rs.getInt("trip_num"), rs.getInt("num"),
				rs.getBoolean("left_side"), rs.getString("tag"), instruction(rs.getString("turn"), rs.getString("lanes"),
				rs.getBoolean("mute")), Sql.bigint(rs, "other"), Sql.integer(rs, "other_trip"), Sql.integer(rs, "other_num"),
				instruction(rs.getString("b_turn"), rs.getString("b_lanes"), rs.getBoolean("b_mute"))), args.toArray());
	}

	/** how many rows findCheckGroups has in all, and the collisions in them; total: the same without filters */
	public CheckRows countCheckGroups(long runId, long datasetId, boolean data, String code, String level, String stage,
	                                  Boolean leftSide, Integer total) {
		List<Object> args = new java.util.ArrayList<>();
		return jdbc.queryForObject("SELECT COUNT(*) AS n, COALESCE(SUM(trips), 0) AS collisions FROM ("
				+ checkGroups(runId, datasetId, data, code, level, stage, leftSide, args) + ")", (rs, i) -> new CheckRows(
				total == null ? rs.getInt("n") : total, rs.getInt("n"), rs.getInt("collisions")), args.toArray());
	}

	/**
	 * All the steps of the group of findCheckGroups that the collision of a code and lane at a step is in, by trip;
	 * empty when the step has no such collision.
	 */
	public List<CheckTrip> findCheckTrips(long runId, long datasetId, boolean data, long stepId, String code, Integer lane) {
		String table = data ? "dataset_check" : "run_check", owner = data ? "dataset_id" : "run_id";
		long id = data ? datasetId : runId;
		return jdbc.query("SELECT DISTINCT s.trip_num, s.num FROM " + table + " o JOIN step p ON p.id = o.step_id "
				+ "JOIN step s ON s.in_way = p.in_way AND s.node = p.node AND s.out_way = p.out_way "
				+ "JOIN " + table + " k ON k.step_id = s.id AND k." + owner + " = o." + owner
				+ " AND k.code = o.code AND k.lane IS o.lane " + (data ? "" : "AND k.level IS o.level AND k.stage IS o.stage ")
				+ "WHERE o." + owner + " = ? AND o.step_id = ? AND o.code = ? AND o.lane IS ? ORDER BY s.trip_num, s.num",
				(rs, n) -> new CheckTrip(rs.getInt("trip_num"), rs.getInt("num")), id, stepId, code, lane);
	}

	/** the query of the groups, its arguments go to args */
	private static String checkGroups(long runId, long datasetId, boolean data, String code, String level, String stage,
	                                  Boolean leftSide, List<Object> args) {
		String where = data ? "k.dataset_id = ?" : "k.run_id = ?";
		args.add(data ? datasetId : runId);
		for (Object[] f : new Object[][] {{"k.code", code}, {"k.level", data ? null : level}, {"k.stage", data ? null : stage},
				{"t.left_side", leftSide}}) {
			if (f[1] != null) {
				where += " AND " + f[0] + " = ?";
				args.add(f[1]);
			}
		}
		// SQLite takes the bare columns of a group from its row of MIN(step_id)
		return "SELECT k.code, k.lane, " + (data ? "NULL AS level, NULL AS stage, NULL AS other" : "k.level, k.stage, k.other")
				+ ", s.in_way, s.node, s.out_way, t.left_side, COUNT(*) AS trips, MIN(k.step_id) AS step_id FROM "
				+ (data ? "dataset_check k" : "run_check k") + " JOIN step s ON s.id = k.step_id "
				+ "JOIN trip t ON t.dataset_id = s.dataset_id AND t.num = s.trip_num WHERE " + where
				+ " GROUP BY k.code, k.lane, " + (data ? "" : "k.level, k.stage, ") + "s.in_way, s.node, s.out_way";
	}

	private static String instruction(String turn, String lanes, boolean mute) {
		return turn == null ? null : TurnLanesBaseService.instruction(turn, lanes, mute);
	}

	public void deleteDatasetChecks(long datasetId) {
		jdbc.update("DELETE FROM dataset_check WHERE dataset_id = ?", datasetId);
		jdbc.update("UPDATE dataset SET collisions = NULL, collided = NULL WHERE id = ?", datasetId);
	}

	/** the data of the dataset is checked: by its first run, or anew by a check */
	public boolean hasDatasetChecks(long datasetId) {
		return Boolean.TRUE.equals(jdbc.queryForObject("SELECT EXISTS (SELECT 1 FROM dataset_check WHERE dataset_id = ?)",
				Boolean.class, datasetId));
	}

	public void insertControl(long runId, Control c) {
		jdbc.update("INSERT INTO run_trip(run_id, trip_num, differs) VALUES (?, ?, ?)", runId, c.trip(), c.differs());
	}

	public Optional<Control> findControl(long runId, int tripNum) {
		return jdbc.query("SELECT trip_num, differs FROM run_trip WHERE run_id = ? AND trip_num = ?",
				(rs, n) -> new Control(rs.getInt("trip_num"), rs.getString("differs")), runId, tripNum).stream().findFirst();
	}

	public ControlPair findControls(long runA, long runB) {
		return jdbc.queryForObject("SELECT COUNT(*) AS trips, COUNT(a.differs) AS a, COUNT(b.differs) AS b, "
				+ "COUNT(CASE WHEN a.differs IS NOT b.differs THEN 1 END) AS unlike FROM run_trip a "
				+ "JOIN run_trip b ON b.run_id = ? AND b.trip_num = a.trip_num WHERE a.run_id = ?",
				(rs, n) -> new ControlPair(rs.getInt("trips"), rs.getInt("a"), rs.getInt("b"), rs.getInt("unlike")), runB, runA);
	}

	private static final Map<String, String> TRIP_ORDER = Map.of("num", "t.num", "obf", "t.obf", "steps",
			"COUNT(rr.step_id)", "instructions", "COUNT(rr.turn)", "error", "MAX(rr.error)", "control", "c.differs");

	/** rerouted: only the ones it drove otherwise; ownDiffers: only the ones its own route is another on; sort: a key of TRIP_ORDER or null */
	public List<RunTrip> findTrips(long runId, boolean rerouted, boolean ownDiffers, String sort, boolean desc, int offset,
	                               int limit) {
		return jdbc.query("SELECT t.num, t.\"start\", t.\"end\", t.obf, COUNT(rr.step_id) AS steps, "
				+ "COUNT(rr.turn) AS instructions, MAX(rr.error) AS error, "
				+ "c.trip_num IS NOT NULL AS controlled, c.differs FROM run r "
				// '+' and CROSS keep SQLite at one trip after another: else it reads all the steps for each of them
				+ "JOIN trip t ON t.dataset_id = r.dataset_id AND +t.num <= r.progress "
				+ "CROSS JOIN step s ON s.dataset_id = t.dataset_id AND s.trip_num = t.num "
				+ "LEFT JOIN run_step rr ON rr.run_id = r.id AND rr.step_id = s.id "
				+ "LEFT JOIN run_trip c ON c.run_id = r.id AND c.trip_num = t.num "
				+ "WHERE r.id = ? " + (ownDiffers ? "AND c.differs IS NOT NULL " : "")
				// by the index of the errors
				+ (rerouted ? "AND t.num IN (SELECT e.trip_num FROM run_step x JOIN step e ON e.id = x.step_id "
				+ "WHERE x.run_id = " + runId + " AND x.error IS NOT NULL) " : "") + "GROUP BY t.num "
				+ Sql.order(TRIP_ORDER, sort, desc) + "LIMIT ? OFFSET ?", RUN_TRIP, runId, limit, offset);
	}

	/** what a run said on one trip, in the order of its steps */
	public List<RunStep> findSteps(long runId, int tripNum) {
		return jdbc.query("SELECT rr.* FROM run r JOIN step s ON s.dataset_id = r.dataset_id AND s.trip_num = ? "
				+ "JOIN run_step rr ON rr.run_id = r.id AND rr.step_id = s.id WHERE r.id = ? ORDER BY s.num", RUN_STEP,
				tripNum, runId);
	}

	public Optional<RunStep> findStep(long runId, long stepId) {
		return jdbc.query("SELECT * FROM run_step WHERE run_id = ? AND step_id = ?", RUN_STEP, runId, stepId).stream()
				.findFirst();
	}
}
