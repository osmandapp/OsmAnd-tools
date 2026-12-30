package net.osmand.server;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import javax.sql.DataSource;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ScriptUtils;

import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository;

/**
 * turn-lanes.db of /admin/turn-lanes: a SQLite file of its own, operation.db has another table named "run".
 */
@Configuration
public class TurnLanesRepositoryConfiguration {

	private static final Log LOG = LogFactory.getLog(TurnLanesRepositoryConfiguration.class);

	/** PRAGMA user_version of {@link #SCHEMA} */
	static final int SCHEMA_VERSION = 16;
	/** what makes a file of revision 3 one of revision 4 */
	private static final String[] FROM_3 = {
			"ALTER TABLE dataset ADD COLUMN updated INTEGER",
			"ALTER TABLE run ADD COLUMN updated INTEGER",
			"CREATE INDEX run_result_error_idx ON run_result(run_id) WHERE error IS NOT NULL",
			"PRAGMA user_version = 4"};
	/** of revision 4 one of revision 5; the steps of the diffs there are need the runs, TurnLanesAssessmentService fills them */
	private static final String[] FROM_4 = {
			"CREATE TABLE diff_step (diff_id INTEGER NOT NULL REFERENCES diff(id) ON DELETE CASCADE, "
					+ "step_id INTEGER NOT NULL REFERENCES step(id), PRIMARY KEY (diff_id, step_id)) WITHOUT ROWID",
			"CREATE INDEX diff_step_step_idx ON diff_step(step_id)",
			"PRAGMA user_version = 5"};
	/** of revision 5 one of revision 6: every run there is searched its routes itself */
	private static final String[] FROM_5 = {
			"ALTER TABLE trip ADD COLUMN route TEXT",
			"ALTER TABLE run ADD COLUMN own_routes INTEGER NOT NULL DEFAULT 1 CHECK (own_routes IN (0,1))",
			"PRAGMA user_version = 6"};
	/** of revision 6 one of revision 7 */
	private static final String[] FROM_6 = {
			"CREATE TABLE run_control (run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE, "
					+ "trip_num INTEGER NOT NULL, differs TEXT, PRIMARY KEY (run_id, trip_num)) WITHOUT ROWID",
			"PRAGMA user_version = 7"};
	/** of revision 7 one of revision 8: the names say what a row is, a step and a trip after a run */
	private static final String[] FROM_7 = {
			"ALTER TABLE run_result RENAME TO run_step",
			"ALTER TABLE run_control RENAME TO run_trip",
			"DROP INDEX run_result_step_idx",
			"DROP INDEX run_result_error_idx",
			"CREATE INDEX run_step_step_idx ON run_step(step_id)",
			"CREATE INDEX run_step_error_idx ON run_step(run_id) WHERE error IS NOT NULL",
			"PRAGMA user_version = 8"};
	/** of revision 8 one of revision 9: a dataset may limit the steps of a trip, a run keeps when it started */
	private static final String[] FROM_8 = {
			"ALTER TABLE dataset ADD COLUMN max_steps INTEGER CHECK (max_steps > 0)",
			"ALTER TABLE run ADD COLUMN started INTEGER",
			"PRAGMA user_version = 9"};
	/** of revision 9 one of revision 10: where the build began a segment of its route is not known of the runs before */
	private static final String[] FROM_9 = {
			"ALTER TABLE run_step ADD COLUMN segment_start INTEGER CHECK (segment_start IN (0,1))",
			"PRAGMA user_version = 10"};
	/**
	 * of revision 10 one of revision 11: the counts the lists show, stored as they never change; the ones of the
	 * assessments by {@link TurnLanesAssessmentRepository#PAIR_COUNTS} after it
	 */
	private static final String[] FROM_10 = {
			"ALTER TABLE dataset ADD COLUMN nodes INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE run ADD COLUMN nodes INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE run ADD COLUMN instructions INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE run ADD COLUMN segments INTEGER DEFAULT 0",
			"ALTER TABLE assessment ADD COLUMN nodes INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE assessment ADD COLUMN instructions_a INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE assessment ADD COLUMN instructions_b INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE assessment ADD COLUMN segments_a INTEGER",
			"ALTER TABLE assessment ADD COLUMN segments_b INTEGER",
			"UPDATE dataset SET nodes = (SELECT COUNT(*) FROM step s WHERE s.dataset_id = dataset.id)",
			"UPDATE run SET (nodes, instructions, segments) = (SELECT COUNT(*), COUNT(x.turn), SUM(x.segment_start) "
					+ "FROM run_step x WHERE x.run_id = run.id)",
			"PRAGMA user_version = 11"};
	/** of revision 11 one of revision 12: the runs before it and their datasets are checked on request */
	private static final String[] FROM_11 = {
			"CREATE TABLE run_check (run_id INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE, "
					+ "step_id INTEGER NOT NULL REFERENCES step(id), code TEXT NOT NULL, lane INTEGER, "
					+ "level TEXT CHECK (level IN ('PROOF','LEAD')), stage TEXT, other INTEGER)",
			"CREATE INDEX run_check_idx ON run_check(run_id, code)",
			"CREATE INDEX run_check_step_idx ON run_check(step_id)",
			"CREATE TABLE dataset_check (dataset_id INTEGER NOT NULL REFERENCES dataset(id) ON DELETE CASCADE, "
					+ "step_id INTEGER NOT NULL REFERENCES step(id) ON DELETE CASCADE, code TEXT NOT NULL, lane INTEGER)",
			"CREATE INDEX dataset_check_idx ON dataset_check(dataset_id, code)",
			"CREATE INDEX dataset_check_step_idx ON dataset_check(step_id)",
			"ALTER TABLE dataset ADD COLUMN exits_of INTEGER",
			"PRAGMA user_version = 12"};
	/** of revision 12 one of revision 13: which of the ones known before a person has confirmed was not kept */
	private static final String[] FROM_12 = {
			"ALTER TABLE diff ADD COLUMN carried INTEGER NOT NULL DEFAULT 0 CHECK (carried IN (0,1))",
			"UPDATE diff SET carried = 1 WHERE prob = 1 AND verdict IS NOT NULL",
			"PRAGMA user_version = 13"};
	/** of revision 13 one of revision 14: the trips with a difference, counted for every look at the list before */
	private static final String[] FROM_13 = {
			"ALTER TABLE assessment ADD COLUMN changed INTEGER NOT NULL DEFAULT 0",
			TurnLanesAssessmentRepository.COUNT_CHANGED,
			"PRAGMA user_version = 14"};
	/**
	 * of revision 14 one of revision 15: the places and the collisions the lists show. What an all exits dataset was
	 * made of was kept as its message. A run with no collisions is taken as one not checked: the difference was not kept
	 */
	private static final String[] FROM_14 = {
			"ALTER TABLE dataset ADD COLUMN places INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE dataset ADD COLUMN exit_places INTEGER",
			"ALTER TABLE dataset ADD COLUMN exit_collided INTEGER",
			"ALTER TABLE dataset ADD COLUMN exit_driven INTEGER",
			"ALTER TABLE dataset ADD COLUMN collisions INTEGER",
			"ALTER TABLE dataset ADD COLUMN collided INTEGER",
			"ALTER TABLE run ADD COLUMN places INTEGER NOT NULL DEFAULT 0",
			"ALTER TABLE run ADD COLUMN strong INTEGER",
			"ALTER TABLE run ADD COLUMN soft INTEGER",
			"ALTER TABLE run ADD COLUMN collided INTEGER",
			"UPDATE dataset SET exit_places = CAST(substr(error, 8) AS INTEGER), "
					+ "exit_collided = CAST(substr(error, instr(error, '(') + 1) AS INTEGER), "
					+ "exit_driven = CAST(substr(error, instr(error, 'exits ') + 6) AS INTEGER), error = NULL "
					+ "WHERE exits_of IS NOT NULL AND error LIKE 'Places % with collisions), driven to their exits %'",
			TurnLanesDatasetRepository.COUNT_PLACES,
			TurnLanesRunRepository.COUNT_PLACES,
			TurnLanesRunRepository.COUNT_DATA_COLLISIONS + " WHERE id IN (SELECT dataset_id FROM dataset_check)",
			TurnLanesRunRepository.COUNT_COLLISIONS + " WHERE id IN (SELECT run_id FROM run_check)",
			"PRAGMA user_version = 15"};
	/** of revision 15 one of revision 16: the trips of a dataset made anew on newer maps are another dataset */
	private static final String[] FROM_15 = {
			"ALTER TABLE dataset ADD COLUMN version_of INTEGER",
			"PRAGMA user_version = 16"};
	private static final String[][] UPGRADES = {FROM_3, FROM_4, FROM_5, FROM_6, FROM_7, FROM_8, FROM_9, FROM_10, FROM_11,
			FROM_12, FROM_13, FROM_14, FROM_15};

	/** makes a new file; a change here needs the next SCHEMA_VERSION and its step in {@link #UPGRADES} */
	public static final String SCHEMA = """
			-- Turn-lanes: SQLite schema, revision 16; 11 tables.
			-- Needs its own file, turn-lanes.db: operation.db already has another table named "run".
			-- Works with SQLite >= 3.24 (the server runs 3.34.0, which has no STRICT tables).
			--
			-- Conventions
			--   * time is INTEGER, milliseconds since 1970; booleans are 0/1; coordinates are 'lat, lon' text
			--   * NULL means "none": turn IS NULL = the build drove the step silently
			--   * an instruction as one string: '[MUTE] TL:+TL|C' (expect, trace)
			--
			-- For every connection, not stored in the file:
			--   PRAGMA foreign_keys = ON;
			--   PRAGMA busy_timeout = 10000;
			-- Once, stored in the file:
			PRAGMA journal_mode = WAL;

			BEGIN;

			-- A generated set of trips.
			CREATE TABLE dataset (
			  id             INTEGER PRIMARY KEY,
			  name           TEXT    NOT NULL,
			  created        INTEGER NOT NULL,
			  labels         TEXT    NOT NULL DEFAULT '',
			  obf_folder     TEXT    NOT NULL,
			  obf_prefixes   TEXT    NOT NULL DEFAULT '',
			  limit_trips    INTEGER NOT NULL CHECK (limit_trips > 0),
			  max_drive_ways INTEGER CHECK (max_drive_ways > 0),   -- trips through one junction at most, NULL: no limit
			  max_steps      INTEGER CHECK (max_steps > 0),        -- steps of a trip at most, NULL: no limit
			  profile        TEXT    NOT NULL DEFAULT 'car',
			  level          TEXT,
			  min_km         REAL,
			  max_km         REAL,
			  obfs           TEXT,             -- JSON [{name, date, hash}], the maps really used
			  status         TEXT    NOT NULL DEFAULT 'QUEUED'
			                 CHECK (status IN ('QUEUED','RUNNING','DONE','FAILED','CANCELLED')),
			  progress       INTEGER NOT NULL DEFAULT 0,   -- trips built
			  error          TEXT,
			  updated        INTEGER,          -- the last change of status, name or labels
			  nodes          INTEGER NOT NULL DEFAULT 0,   -- steps of its trips
			  places         INTEGER NOT NULL DEFAULT 0,   -- different places (in_way, node) of them, counted when it is made
			  exits_of       INTEGER,          -- all exits: the run whose places its trips go through to every road out, see
			                                   -- TurnLanesExits; limit_trips is of places then. NULL: trips between buildings
			  exit_places    INTEGER,          -- all exits: the places taken, how many of them had a collision in that run or
			  exit_collided  INTEGER,          -- its data, and to how many at least one exit was driven
			  exit_driven    INTEGER,
			  collisions     INTEGER,          -- rows of dataset_check and the different places they are at; NULL: not checked
			  collided       INTEGER,
			  version_of     INTEGER,          -- the dataset whose trips these are, from the same starts to the same ends on newer maps
			  CHECK (min_km IS NULL OR max_km IS NULL OR min_km <= max_km)
			);

			-- One route of a dataset.
			CREATE TABLE trip (
			  dataset_id INTEGER NOT NULL REFERENCES dataset(id) ON DELETE CASCADE,
			  num        INTEGER NOT NULL,
			  created    INTEGER NOT NULL,
			  "start"    TEXT    NOT NULL,
			  "end"      TEXT    NOT NULL,
			  left_side  INTEGER NOT NULL DEFAULT 0 CHECK (left_side IN (0,1)),
			  obf        TEXT    NOT NULL,
			  route      TEXT,                 -- the roads of it as the router found them, see TurnLanesContext.route; NULL: made before revision 6
			  PRIMARY KEY (dataset_id, num)
			);

			-- Every move of a trip from one road to the next and every node where it passes a side road, in order, whether or not
			-- it has an instruction.
			CREATE TABLE step (
			  id         INTEGER PRIMARY KEY,
			  dataset_id INTEGER NOT NULL,
			  trip_num   INTEGER NOT NULL,
			  num        INTEGER NOT NULL,
			  in_way     INTEGER NOT NULL,
			  out_way    INTEGER NOT NULL,
			  node       TEXT    NOT NULL,
			  context    TEXT    NOT NULL,     -- JSON facts about the place: in, out, angle, angle_far, length, attached, dual, signals
			  UNIQUE (dataset_id, trip_num, num),
			  FOREIGN KEY (dataset_id, trip_num) REFERENCES trip(dataset_id, num) ON DELETE CASCADE
			);
			CREATE INDEX step_place_idx ON step(in_way, node, out_way);

			-- A dataset driven by one build.
			CREATE TABLE run (
			  id         INTEGER PRIMARY KEY,
			  dataset_id INTEGER NOT NULL REFERENCES dataset(id),
			  source     TEXT    NOT NULL CHECK (source IN ('server','night','local')),
			  branch     TEXT    NOT NULL CHECK (branch <> ''),
			  "commit"   TEXT    NOT NULL DEFAULT '',     -- '' when unknown: NULLs would not collide in UNIQUE
			  status     TEXT    NOT NULL DEFAULT 'QUEUED'
			             CHECK (status IN ('QUEUED','RUNNING','DONE','FAILED','CANCELLED')),
			  progress   INTEGER NOT NULL DEFAULT 0,      -- trips driven
			  error      TEXT,
			  created    INTEGER NOT NULL,
			  started    INTEGER,                         -- when it began to run; NULL: not yet, or made before revision 9
			  updated    INTEGER,                         -- the last change of status
			  own_routes INTEGER NOT NULL DEFAULT 1 CHECK (own_routes IN (0,1)),   -- 0: the build was given the routes of the trips
			  nodes        INTEGER NOT NULL DEFAULT 0,    -- steps driven
			  instructions INTEGER NOT NULL DEFAULT 0,    -- of them the ones with an instruction
			  segments     INTEGER DEFAULT 0,             -- segments its routes began; NULL: driven before revision 10
			  places       INTEGER NOT NULL DEFAULT 0,    -- different places (in_way, node) of its steps, counted at its end
			  strong       INTEGER,                       -- rows of run_check of level PROOF and LEAD, and the different
			  soft         INTEGER,                       -- places they are at; NULL: not checked
			  collided     INTEGER,
			  UNIQUE (dataset_id, branch, "commit")
			);

			-- A step after the run: what the build said there. A row exists for every step the build drove.
			CREATE TABLE run_step (
			  run_id  INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
			  step_id INTEGER NOT NULL REFERENCES step(id),
			  turn    TEXT,
			  lanes   TEXT,
			  mute    INTEGER NOT NULL DEFAULT 0 CHECK (mute IN (0,1)),
			  dist_to INTEGER,                 -- metres to the next instruction
			  trace   TEXT,                    -- JSON {ok, stages: [[method, instruction], ...]}, NULL when no stage gave any
			  error   TEXT,                    -- the route left the trip at this step; the trip is out of every diff
			  segment_start INTEGER CHECK (segment_start IN (0,1)),   -- 1: a segment of the build's route begins here, 0: inside one; NULL: error, or before revision 10
			  PRIMARY KEY (run_id, step_id),
			  CHECK (turn IS NOT NULL OR (lanes IS NULL AND mute = 0)),
			  CHECK (error IS NULL OR turn IS NULL)
			);
			CREATE INDEX run_step_step_idx ON run_step(step_id);
			-- the trips a run drove otherwise: for the list of runs
			CREATE INDEX run_step_error_idx ON run_step(run_id) WHERE error IS NOT NULL;

			-- A trip after the run: whether the build takes the route of the trip by itself too.
			-- A row exists for the trips it was asked that of only: every 50th one of a run given the routes.
			CREATE TABLE run_trip (
			  run_id   INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
			  trip_num INTEGER NOT NULL,
			  differs  TEXT,                   -- where its own route leaves the trip, NULL when it does not
			  PRIMARY KEY (run_id, trip_num)
			) WITHOUT ROWID;

			-- A fix A -> B under one version of the rules.
			CREATE TABLE assessment (
			  run_a      INTEGER NOT NULL REFERENCES run(id),
			  run_b      INTEGER NOT NULL REFERENCES run(id),
			  rules_ver  INTEGER NOT NULL CHECK (rules_ver > 0),
			  estimation REAL    CHECK (estimation BETWEEN 0 AND 1),
			  approved   INTEGER CHECK (approved IN (0,1)),   -- NULL until decided; then the pair is read-only
			  comment    TEXT,
			  author     TEXT,
			  created    INTEGER NOT NULL,
			  updated    INTEGER,
			  -- of the trips neither run lost, counted when it is made
			  nodes          INTEGER NOT NULL DEFAULT 0,
			  instructions_a INTEGER NOT NULL DEFAULT 0,
			  instructions_b INTEGER NOT NULL DEFAULT 0,
			  segments_a     INTEGER,          -- NULL: a run driven before revision 10
			  segments_b     INTEGER,
			  changed        INTEGER NOT NULL DEFAULT 0,   -- trips with a difference: the different trips of its diff_step
			  PRIMARY KEY (run_a, run_b, rules_ver),
			  CHECK (run_a <> run_b)
			);
			CREATE INDEX assessment_run_b_idx ON assessment(run_b);

			-- One place, one way on from it and one pair of answers, over all the trips that have them.
			CREATE TABLE diff (
			  id        INTEGER PRIMARY KEY,
			  run_a     INTEGER NOT NULL,
			  run_b     INTEGER NOT NULL,
			  rules_ver INTEGER NOT NULL,
			  step_id   INTEGER NOT NULL REFERENCES step(id),          -- the one of diff_step it is classed by and shown at
			  turn_a    TEXT,
			  lanes_a   TEXT,
			  mute_a    INTEGER NOT NULL DEFAULT 0 CHECK (mute_a IN (0,1)),
			  turn_b    TEXT,
			  lanes_b   TEXT,
			  mute_b    INTEGER NOT NULL DEFAULT 0 CHECK (mute_b IN (0,1)),
			  weight    INTEGER NOT NULL CHECK (weight >= 0),          -- trips with this difference: the different trips of diff_step
			  dist      REAL    NOT NULL CHECK (dist BETWEEN 0 AND 100),
			  dist_a    REAL    CHECK (dist_a BETWEEN 0 AND 100),
			  dist_b    REAL    CHECK (dist_b BETWEEN 0 AND 100),
			  type      TEXT    NOT NULL CHECK (type IN ('T1','T2','T3')),
			  rules     TEXT    NOT NULL,                              -- JSON {"R1": true, ...}
			  class     TEXT    NOT NULL,
			  prob      REAL    CHECK (prob > 0 AND prob <= 1),        -- NULL: not in the sample
			  verdict   TEXT    CHECK (verdict IN ('GREEN','YELLOW','RED')),
			  carried   INTEGER NOT NULL DEFAULT 0 CHECK (carried IN (0,1)),   -- 1: expect, comment, author, updated are of another pair, nobody gave a verdict here
			  expect    TEXT,
			  comment   TEXT,
			  author    TEXT,
			  updated   INTEGER,
			  UNIQUE (run_a, run_b, step_id, rules_ver),
			  FOREIGN KEY (run_a, run_b, rules_ver) REFERENCES assessment(run_a, run_b, rules_ver)
			);
			-- finds the last expect of a step for the next fixes on the same dataset
			CREATE INDEX diff_step_idx ON diff(step_id, updated);

			-- Every step a difference is at: which trips it changes and where. A trip may have it more than once.
			CREATE TABLE diff_step (
			  diff_id INTEGER NOT NULL REFERENCES diff(id) ON DELETE CASCADE,
			  step_id INTEGER NOT NULL REFERENCES step(id),
			  PRIMARY KEY (diff_id, step_id)
			) WITHOUT ROWID;
			CREATE INDEX diff_step_step_idx ON diff_step(step_id);

			-- What no way of giving the arrows of turn:lanes to the roads ahead allows, see TurnLanesCollisions: of what the run
			-- said at a step with turn:lanes, of two trips through one place. Made as the run drives.
			CREATE TABLE run_check (
			  run_id  INTEGER NOT NULL REFERENCES run(id) ON DELETE CASCADE,
			  step_id INTEGER NOT NULL REFERENCES step(id),
			  code    TEXT    NOT NULL,        -- TurnLanesCollisions.Code
			  lane    INTEGER,                 -- 0 is the leftmost lane; NULL: the place as a whole
			  level   TEXT    CHECK (level IN ('PROOF','LEAD')),   -- of an answer: whether it holds even when a lane only has to lead past the node
			  stage   TEXT,                    -- the first stage of the trace that has it
			  other   INTEGER                  -- CROSSING: the step of the route to the right
			);
			CREATE INDEX run_check_idx ON run_check(run_id, code);
			CREATE INDEX run_check_step_idx ON run_check(step_id);

			-- The same of the data of a step with turn:lanes, whatever a build says there. Made by the first run of the dataset.
			CREATE TABLE dataset_check (
			  dataset_id INTEGER NOT NULL REFERENCES dataset(id) ON DELETE CASCADE,
			  step_id    INTEGER NOT NULL REFERENCES step(id) ON DELETE CASCADE,
			  code       TEXT    NOT NULL,     -- TurnLanesCollisions.Code: NO_EXIT, NO_ENTRY, ORDER, LANE_COUNT
			  lane       INTEGER               -- 0 is the leftmost lane; NULL: the place as a whole
			);
			CREATE INDEX dataset_check_idx ON dataset_check(dataset_id, code);
			CREATE INDEX dataset_check_step_idx ON dataset_check(step_id);

			PRAGMA user_version = 16;

			COMMIT;
			""";

	@Bean
	@ConfigurationProperties(prefix = "spring.turnlanesdatasource")
	public DataSourceProperties turnLanesDataSourceProperties() {
		return new DataSourceProperties();
	}

	@Bean(name = "turnLanesDataSource")
	public DataSource turnLanesDataSource() {
		try {
			DataSource ds = turnLanesDataSourceProperties().initializeDataSourceBuilder().build();
			initialize(ds);
			return ds;
		} catch (Exception e) {
			LOG.warn("WARN - Turn-lanes database is not configured: " + e.getMessage());
		}
		return DatasourceConfiguration.emptyDataSource();
	}

	@Bean(name = "turnLanesJdbcTemplate")
	public JdbcTemplate turnLanesJdbcTemplate(@Qualifier("turnLanesDataSource") DataSource ds) {
		return new JdbcTemplate(ds);
	}

	/** the counts of the assessments made before revision 11: a second or two each */
	private static void countPairs(Connection c) throws SQLException {
		List<long[]> pairs = new ArrayList<>();
		try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT DISTINCT run_a, run_b FROM assessment")) {
			while (rs.next()) {
				pairs.add(new long[] {rs.getLong(1), rs.getLong(2)});
			}
		}
		String sql = TurnLanesAssessmentRepository.PAIR_COUNTS.replace(":a", "?1").replace(":b", "?2");
		try (PreparedStatement count = c.prepareStatement(sql); PreparedStatement set = c.prepareStatement(
				"UPDATE assessment SET nodes = ?, instructions_a = ?, instructions_b = ?, segments_a = ?, segments_b = ? "
						+ "WHERE run_a = ? AND run_b = ?")) {
			for (long[] p : pairs) {
				count.setLong(1, p[0]);
				count.setLong(2, p[1]);
				try (ResultSet rs = count.executeQuery()) {
					rs.next();
					for (int i = 1; i <= 5; i++) {
						set.setObject(i, rs.getObject(i));
					}
				}
				set.setLong(6, p[0]);
				set.setLong(7, p[1]);
				set.executeUpdate();
			}
		}
		LOG.info("Turn-lanes: counted " + pairs.size() + " pairs of runs for revision 11");
	}

	/** creates the tables of a new file; what ran when the server stopped is not going to finish */
	public static void initialize(DataSource ds) throws SQLException {
		try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
			int version;
			try (ResultSet rs = st.executeQuery("PRAGMA user_version")) {
				version = rs.next() ? rs.getInt(1) : 0;
			}
			if (version == 0) {
				ScriptUtils.executeSqlScript(c, new ByteArrayResource(SCHEMA.getBytes(StandardCharsets.UTF_8)));
			} else if (version >= 3 && version < SCHEMA_VERSION) {
				c.setAutoCommit(false);
				for (int from = version; from < SCHEMA_VERSION; from++) {
					for (String sql : UPGRADES[from - 3]) {
						st.executeUpdate(sql);
					}
				}
				if (version < 11) {
					countPairs(c);
				}
				c.commit();
				c.setAutoCommit(true);
			} else if (version != SCHEMA_VERSION) {
				throw new SQLException("schema " + version + ", this server needs " + SCHEMA_VERSION);
			}
			for (String table : new String[] {"dataset", "run"}) {
				st.executeUpdate("UPDATE " + table + " SET status = 'FAILED', error = 'Interrupted by a server restart' "
						+ "WHERE status IN ('QUEUED', 'RUNNING')");
			}
		}
	}
}
