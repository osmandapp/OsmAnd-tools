package net.osmand.server.api.turnlanes.repo;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonRawValue;

/** dataset, trip and step: the trips and every place on them, as the generation left them */
@Repository
public class TurnLanesDatasetRepository {

	/** of a job that fills a dataset or a run */
	public enum Status {
		QUEUED, RUNNING, DONE, FAILED, CANCELLED
	}

	public static class Dataset {
		public long id;
		public String name;
		public long created;
		public String labels = "";
		public String obfFolder;
		public String obfPrefixes = "";
		public int limitTrips;
		/** trips through one junction at most, null: no limit */
		public Integer maxDriveWays;
		/** steps of a trip at most, null: no limit */
		public Integer maxSteps;
		/** all exits: the run whose places the trips go through to every road out; limitTrips is of places then */
		public Long exitsOf;
		/** the dataset whose trips these are, on newer maps; null: the first version */
		public Long versionOf;
		public String profile;
		public String level;
		public Double minKm;
		public Double maxKm;
		/** JSON [{name, date, hash}]: the maps really used */
		@JsonRawValue
		public String obfs;
		public Status status;
		/** trips built */
		public int progress;
		public String error;
		/** the last change of status, name or labels */
		public Long updated;
		/** the steps of its trips, counted as they are made */
		public int nodes;
		/** the different places, road in and node, of its steps: nodes / places is how often a trip comes to one */
		public int places;
		/** all exits: the places taken, the ones of them with a collision in that run or its data, the ones with an exit driven to */
		public Integer exitPlaces;
		public Integer exitCollided;
		public Integer exitDriven;
		/** the collisions of its data and the places they are at, null when it is not checked */
		public Integer collisions;
		public Integer collided;
		/** not stored: how many runs there are on it, a dataset with one can not be deleted */
		public int runs;
		/** not stored: its trips have their routes, a build can be given them */
		public boolean routes;
		/** not stored: the map the trips are being made of */
		public String phase;
	}

	/** @param route what a build is given to drive, null in the datasets made before it was kept */
	public record Trip(long datasetId, int num, long created, String start, String end, boolean leftSide, String obf,
	                   @JsonIgnore String route) {
	}

	/** a trip in a list, length in metres: what is between its first and its last step */
	public record TripRow(int num, String start, String end, boolean leftSide, String obf, int steps, int length) {
	}

	/** how much of a dataset is of one map */
	public record ObfCount(String obf, int trips, int steps) {
	}

	public record Step(long id, long datasetId, int tripNum, int num, long inWay, long outWay, String node,
	                   @JsonRawValue String context) {
	}

	private static final RowMapper<Dataset> DATASET = (rs, n) -> {
		Dataset d = new Dataset();
		d.id = rs.getLong("id");
		d.name = rs.getString("name");
		d.created = rs.getLong("created");
		d.labels = rs.getString("labels");
		d.obfFolder = rs.getString("obf_folder");
		d.obfPrefixes = rs.getString("obf_prefixes");
		d.limitTrips = rs.getInt("limit_trips");
		d.maxDriveWays = Sql.integer(rs, "max_drive_ways");
		d.maxSteps = Sql.integer(rs, "max_steps");
		d.exitsOf = Sql.bigint(rs, "exits_of");
		d.versionOf = Sql.bigint(rs, "version_of");
		d.profile = rs.getString("profile");
		d.level = rs.getString("level");
		d.minKm = Sql.real(rs, "min_km");
		d.maxKm = Sql.real(rs, "max_km");
		d.obfs = rs.getString("obfs");
		d.status = Status.valueOf(rs.getString("status"));
		d.progress = rs.getInt("progress");
		d.error = rs.getString("error");
		d.updated = Sql.bigint(rs, "updated");
		d.runs = rs.getInt("runs");
		d.nodes = rs.getInt("nodes");
		d.places = rs.getInt("places");
		d.exitPlaces = Sql.integer(rs, "exit_places");
		d.exitCollided = Sql.integer(rs, "exit_collided");
		d.exitDriven = Sql.integer(rs, "exit_driven");
		d.collisions = Sql.integer(rs, "collisions");
		d.collided = Sql.integer(rs, "collided");
		d.routes = rs.getBoolean("routes");
		return d;
	};
	private static final RowMapper<Trip> TRIP = (rs, n) -> new Trip(rs.getLong("dataset_id"), rs.getInt("num"),
			rs.getLong("created"), rs.getString("start"), rs.getString("end"), rs.getBoolean("left_side"),
			rs.getString("obf"), rs.getString("route"));
	static final RowMapper<Step> STEP = (rs, n) -> new Step(rs.getLong("id"), rs.getLong("dataset_id"),
			rs.getInt("trip_num"), rs.getInt("num"), rs.getLong("in_way"), rs.getLong("out_way"), rs.getString("node"),
			rs.getString("context"));

	private static final String SELECT = "SELECT d.*, (SELECT COUNT(*) FROM run r WHERE r.dataset_id = d.id) AS runs, "
			// all the trips have it or none
			+ "(SELECT t.route IS NOT NULL FROM trip t WHERE t.dataset_id = d.id AND t.num = 1) AS routes FROM dataset d ";

	/** of every dataset, or with a WHERE of some: it reads all their steps */
	public static final String COUNT_PLACES = "UPDATE dataset SET places = (SELECT COUNT(*) FROM "
			+ "(SELECT DISTINCT s.in_way, s.node FROM step s WHERE s.dataset_id = dataset.id))";

	private final JdbcTemplate jdbc;

	public TurnLanesDatasetRepository(@Qualifier("turnLanesJdbcTemplate") JdbcTemplate jdbc) {
		this.jdbc = jdbc;
	}

	public List<Dataset> findAll() {
		return jdbc.query(SELECT + "ORDER BY d.created DESC, d.id DESC", DATASET);
	}

	public Optional<Dataset> find(long id) {
		return jdbc.query(SELECT + "WHERE d.id = ?", DATASET, id).stream().findFirst();
	}

	public void insert(Dataset d) {
		GeneratedKeyHolder key = new GeneratedKeyHolder();
		jdbc.update(c -> {
			PreparedStatement ps = c.prepareStatement("INSERT INTO dataset(name, created, labels, obf_folder, "
					+ "obf_prefixes, limit_trips, max_drive_ways, max_steps, profile, level, min_km, max_km, status, updated, exits_of, version_of) "
					+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", Statement.RETURN_GENERATED_KEYS);
			Sql.set(ps, d.name, d.created, d.labels, d.obfFolder, d.obfPrefixes, d.limitTrips, d.maxDriveWays, d.maxSteps,
					d.profile, d.level, d.minKm, d.maxKm, d.status.name(), d.created, d.exitsOf, d.versionOf);
			return ps;
		}, key);
		d.id = Objects.requireNonNull(key.getKey()).longValue();
	}

	/** the ones made of its trips on newer maps */
	public List<Dataset> findVersions(long id) {
		return jdbc.query(SELECT + "WHERE d.version_of = ? ORDER BY d.id", DATASET, id);
	}

	public void setNameAndLabels(long id, String name, String labels) {
		jdbc.update("UPDATE dataset SET name = ?, labels = ?, updated = ? WHERE id = ?", name, labels,
				System.currentTimeMillis(), id);
	}

	public void setStatus(long id, Status status, String error) {
		jdbc.update("UPDATE dataset SET status = ?, error = ?, updated = ? WHERE id = ?", status.name(), error,
				System.currentTimeMillis(), id);
	}

	public void setObfs(long id, String obfs) {
		jdbc.update("UPDATE dataset SET obfs = ? WHERE id = ?", obfs, id);
	}

	public void countPlaces(long id) {
		jdbc.update(COUNT_PLACES + " WHERE id = ?", id);
	}

	public void setExits(long id, int places, int collided, int driven) {
		jdbc.update("UPDATE dataset SET exit_places = ?, exit_collided = ?, exit_driven = ? WHERE id = ?", places, collided,
				driven, id);
	}

	/** its trips and steps go with it; refused by the database while there is a run. The next version is one of the version before */
	public boolean delete(long id) {
		jdbc.update("UPDATE dataset SET version_of = (SELECT version_of FROM dataset WHERE id = ?) WHERE version_of = ?", id, id);
		return jdbc.update("DELETE FROM dataset WHERE id = ?", id) > 0;
	}

	/** the next trip of a dataset with its steps; the ids of the steps are given by the database */
	public void insertTrip(Trip t, List<Step> steps) {
		jdbc.update("INSERT INTO trip(dataset_id, num, created, \"start\", \"end\", left_side, obf, route) "
				+ "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", t.datasetId(), t.num(), t.created(), t.start(), t.end(), t.leftSide(),
				t.obf(), t.route());
		jdbc.batchUpdate("INSERT INTO step(dataset_id, trip_num, num, in_way, out_way, node, context) "
				+ "VALUES (?, ?, ?, ?, ?, ?, ?)", steps, 500, (ps, s) -> Sql.set(ps, s.datasetId(), s.tripNum(), s.num(),
				s.inWay(), s.outWay(), s.node(), s.context()));
		jdbc.update("UPDATE dataset SET progress = ?, nodes = nodes + ? WHERE id = ?", t.num(), steps.size(), t.datasetId());
	}

	/** a place for a dataset of all exits: a step where a road with turn:lanes comes to a node with other roads */
	public record ExitPlace(int tripNum, long inWay, String node, boolean collided) {
	}

	/**
	 * The places of the dataset of a run, one step of each; collided: a collision of the run or of the data is there.
	 * The lists of IN depend on nothing of s: SQLite would make them anew for every place.
	 */
	public List<ExitPlace> findExitPlaces(long runId, long datasetId) {
		return jdbc.query("SELECT s.trip_num, s.in_way, s.node, EXISTS (SELECT 1 FROM step x WHERE x.dataset_id = ? "
				+ "AND x.in_way = s.in_way AND x.node = s.node AND (x.id IN (SELECT step_id FROM run_check WHERE run_id = ?) "
				+ "OR x.id IN (SELECT step_id FROM dataset_check WHERE dataset_id = ?))) AS collided "
				+ "FROM step s WHERE s.id IN (SELECT MIN(id) FROM step WHERE dataset_id = ? "
				+ "AND json_extract(context, '$.in.\"turn:lanes\"') IS NOT NULL AND json_array_length(context, '$.attached') > 0 "
				+ "GROUP BY in_way, node) ORDER BY s.id", (rs, n) -> new ExitPlace(rs.getInt("trip_num"),
				rs.getLong("in_way"), rs.getString("node"), rs.getBoolean("collided")), datasetId, runId, datasetId,
				datasetId);
	}

	public List<Trip> findTrips(long datasetId, int offset, int limit) {
		return jdbc.query("SELECT * FROM trip WHERE dataset_id = ? ORDER BY num LIMIT ? OFFSET ?", TRIP, datasetId, limit,
				offset);
	}

	private static final Map<String, String> TRIP_ORDER = Map.of("num", "t.num", "steps", "steps", "length", "length");

	/** of one map, of all of them when null; sort: a key of TRIP_ORDER or null */
	public List<TripRow> findTripRows(long datasetId, String obf, String sort, boolean desc, int offset, int limit) {
		return jdbc.query("SELECT t.*, (SELECT COUNT(*) FROM step s WHERE s.dataset_id = t.dataset_id "
				+ "AND s.trip_num = t.num) AS steps, (SELECT SUM(json_extract(s.context, '$.length')) FROM step s "
				+ "WHERE s.dataset_id = t.dataset_id AND s.trip_num = t.num) AS length "
				+ "FROM trip t WHERE t.dataset_id = ? AND (? IS NULL OR t.obf = ?) "
				+ Sql.order(TRIP_ORDER, sort, desc) + "LIMIT ? OFFSET ?",
				(rs, n) -> new TripRow(rs.getInt("num"), rs.getString("start"), rs.getString("end"),
						rs.getBoolean("left_side"), rs.getString("obf"), rs.getInt("steps"), rs.getInt("length")),
				datasetId, obf, obf, limit, offset);
	}

	public List<ObfCount> countByObf(long datasetId) {
		return jdbc.query("SELECT t.obf, COUNT(*) AS trips, SUM((SELECT COUNT(*) FROM step s "
				+ "WHERE s.dataset_id = t.dataset_id AND s.trip_num = t.num)) AS steps "
				+ "FROM trip t WHERE t.dataset_id = ? GROUP BY t.obf ORDER BY MIN(t.num)", (rs, n) -> new ObfCount(
				rs.getString("obf"), rs.getInt("trips"), rs.getInt("steps")), datasetId);
	}

	public Optional<Trip> findTrip(long datasetId, int num) {
		return jdbc.query("SELECT * FROM trip WHERE dataset_id = ? AND num = ?", TRIP, datasetId, num).stream()
				.findFirst();
	}

	public List<Step> findSteps(long datasetId, int tripNum) {
		return jdbc.query("SELECT * FROM step WHERE dataset_id = ? AND trip_num = ? ORDER BY num", STEP, datasetId,
				tripNum);
	}

	public Optional<Step> findStep(long id) {
		return jdbc.query("SELECT * FROM step WHERE id = ?", STEP, id).stream().findFirst();
	}

	// ---------------------------------------------------------------- shared by the repositories

	/** nullable numbers, which JDBC reads as 0, and the order of a list */
	static final class Sql {

		private Sql() {
		}

		static Integer integer(ResultSet rs, String column) throws SQLException {
			int v = rs.getInt(column);
			return rs.wasNull() ? null : v;
		}

		static Long bigint(ResultSet rs, String column) throws SQLException {
			long v = rs.getLong(column);
			return rs.wasNull() ? null : v;
		}

		static Double real(ResultSet rs, String column) throws SQLException {
			double v = rs.getDouble(column);
			return rs.wasNull() ? null : v;
		}

		static Boolean bool(ResultSet rs, String column) throws SQLException {
			boolean v = rs.getBoolean(column);
			return rs.wasNull() ? null : v;
		}

		/**
		 * ORDER BY a column of a list, the rows without a value last in both directions, then by the trip.
		 *
		 * @param columns what can be asked for, with its expression: nothing of the request gets into the query
		 * @param sort    one of them, null for the order of the trips
		 */
		static String order(Map<String, String> columns, String sort, boolean desc) {
			if (sort == null) {
				return "ORDER BY t.num ";
			}
			String x = columns.get(sort);
			if (x == null) {
				throw new IllegalArgumentException("No such order: " + sort);
			}
			return "ORDER BY " + x + " IS NULL, " + x + (desc ? " DESC" : "") + ", t.num ";
		}

		static void set(PreparedStatement ps, Object... values) throws SQLException {
			for (int i = 0; i < values.length; i++) {
				ps.setObject(i + 1, values[i]);
			}
		}
	}
}
