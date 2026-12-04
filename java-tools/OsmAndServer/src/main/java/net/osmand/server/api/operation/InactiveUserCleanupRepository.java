package net.osmand.server.api.operation;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

/**
 * State for notify-inactive-users: the cycles with their deletion dates and every user taken into a cycle.
 */
@Repository
public class InactiveUserCleanupRepository {

	public static final String STATUS_NOTIFIED = "NOTIFIED";
	public static final String STATUS_DELETED = "DELETED";
	public static final String STATUS_UNDELIVERED = "UNDELIVERED";

	public static final String CATEGORY_HAD_PRO = "had-pro";
	public static final String CATEGORY_NEVER_PRO = "never-pro";

	public static final String CYCLE_DONE = "DONE";

	public record CleanupUser(int userid, String category, String status, int mailsSent, int lastMail,
	                          LocalDateTime undeliveredTime) {
	}

	public record Cycle(Integer id, LocalDate deletionDate, String nextStep) {
	}

	private final JdbcTemplate jdbc;

	public InactiveUserCleanupRepository(@Qualifier("operationJdbcTemplate") JdbcTemplate jdbc) {
		this.jdbc = jdbc;
	}

	public synchronized Optional<CleanupUser> find(int userId) {
		return jdbc.query("SELECT * FROM inactive_cleanup_user WHERE userid = ?", CLEANUP_USER_MAPPER, userId)
				.stream().findFirst();
	}

	public synchronized List<CleanupUser> findAll() {
		return jdbc.query("SELECT * FROM inactive_cleanup_user", CLEANUP_USER_MAPPER);
	}

	public synchronized List<CleanupUser> findListed(int cycleId) {
		return jdbc.query("SELECT * FROM inactive_cleanup_user WHERE cycle_id = ? AND status = ?",
				CLEANUP_USER_MAPPER, cycleId, STATUS_NOTIFIED);
	}

	public synchronized List<CleanupUser> findUndelivered() {
		return jdbc.query("SELECT * FROM inactive_cleanup_user WHERE status = ?", CLEANUP_USER_MAPPER,
				STATUS_UNDELIVERED);
	}

	public synchronized void addToList(int userId, String email, String category, int cycleId) {
		jdbc.update("INSERT OR REPLACE INTO inactive_cleanup_user(userid, email, category, status, cycle_id) " +
				"VALUES (?, ?, ?, ?, ?)", userId, email, category, STATUS_NOTIFIED, cycleId);
	}

	public synchronized void markMailSent(int userId, int mail) {
		jdbc.update("UPDATE inactive_cleanup_user SET mails_sent = mails_sent + 1, last_mail = ?, " +
				"updated_time = CURRENT_TIMESTAMP WHERE userid = ?", mail, userId);
	}

	public synchronized void markUndelivered(int userId) {
		jdbc.update("UPDATE inactive_cleanup_user SET status = ?, undelivered_time = CURRENT_TIMESTAMP, " +
				"updated_time = CURRENT_TIMESTAMP WHERE userid = ?", STATUS_UNDELIVERED, userId);
	}

	public synchronized void markDeleted(int userId) {
		jdbc.update("UPDATE inactive_cleanup_user SET status = ?, deleted_time = CURRENT_TIMESTAMP, " +
				"updated_time = CURRENT_TIMESTAMP WHERE userid = ?", STATUS_DELETED, userId);
	}

	public synchronized void delete(int userId) {
		jdbc.update("DELETE FROM inactive_cleanup_user WHERE userid = ?", userId);
	}

	public synchronized Optional<Cycle> findOpenCycle() {
		return jdbc.query("SELECT * FROM inactive_user_cycle WHERE next_step <> ? ORDER BY id DESC LIMIT 1",
				CYCLE_MAPPER, CYCLE_DONE).stream().findFirst();
	}

	public synchronized Cycle createCycle(LocalDate deletionDate, String nextStep) {
		int id = jdbc.queryForObject("INSERT INTO inactive_user_cycle(deletion_date, next_step) VALUES (?, ?) " +
				"RETURNING id", Integer.class, deletionDate.toString(), nextStep);
		return new Cycle(id, deletionDate, nextStep);
	}

	public synchronized void setNextStep(int cycleId, String nextStep) {
		jdbc.update("UPDATE inactive_user_cycle SET next_step = ?, updated_time = CURRENT_TIMESTAMP WHERE id = ?",
				nextStep, cycleId);
	}

	public synchronized void setDeletionDate(int cycleId, LocalDate deletionDate) {
		jdbc.update("UPDATE inactive_user_cycle SET deletion_date = ?, updated_time = CURRENT_TIMESTAMP WHERE id = ?",
				deletionDate.toString(), cycleId);
	}

	private static final RowMapper<CleanupUser> CLEANUP_USER_MAPPER = (rs, n) -> new CleanupUser(
			rs.getInt("userid"), rs.getString("category"), rs.getString("status"),
			rs.getInt("mails_sent"), rs.getInt("last_mail"), ts(rs, "undelivered_time"));

	private static final RowMapper<Cycle> CYCLE_MAPPER = (rs, n) -> new Cycle(
			rs.getInt("id"), LocalDate.parse(rs.getString("deletion_date")), rs.getString("next_step"));

	private static LocalDateTime ts(ResultSet rs, String column) throws SQLException {
		Timestamp ts = rs.getTimestamp(column);
		return ts == null ? null : ts.toLocalDateTime();
	}
}
