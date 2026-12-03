package net.osmand.server.api.operation;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Repository;

/**
 * State for notify-inactive-users: the current list with its deletion date and the users in it.
 */
@Repository
public class InactiveUserNoticeRepository {

	public static final String STATUS_NOTIFIED = "NOTIFIED";
	public static final String STATUS_DELETED = "DELETED";
	public static final String STATUS_BOUNCED = "BOUNCED";

	public static final String CATEGORY_HAD_PRO = "had-pro";
	public static final String CATEGORY_NEVER_PRO = "never-pro";

	public static final String LIST_DONE = "DONE";

	public record Notice(int userid, String email, String category, String status,
	                     LocalDateTime notifiedTime, LocalDateTime deletedTime,
	                     Integer listId, int mailsSent, int lastMail, LocalDateTime bouncedTime) {
	}

	public record UserList(Integer id, LocalDate deletionDate, String nextStep) {
	}

	private final JdbcTemplate jdbc;

	public InactiveUserNoticeRepository(@Qualifier("operationJdbcTemplate") JdbcTemplate jdbc) {
		this.jdbc = jdbc;
	}

	public Optional<Notice> find(int userId) {
		return jdbc.query("SELECT * FROM inactive_user_notice WHERE userid = ?", MAPPER, userId).stream().findFirst();
	}

	public List<Notice> findAll() {
		return jdbc.query("SELECT * FROM inactive_user_notice", MAPPER);
	}

	public List<Notice> findListed(int listId) {
		return jdbc.query("SELECT * FROM inactive_user_notice WHERE list_id = ? AND status = ?",
				MAPPER, listId, STATUS_NOTIFIED);
	}

	public List<Notice> findBounced() {
		return jdbc.query("SELECT * FROM inactive_user_notice WHERE status = ?", MAPPER, STATUS_BOUNCED);
	}

	public void addToList(int userId, String email, String category, int listId) {
		jdbc.update("INSERT INTO inactive_user_notice(userid, email, category, status, notified_time, list_id, " +
						"mails_sent, last_mail, updated_time) " +
						"VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, ?, 0, 0, CURRENT_TIMESTAMP) " +
						"ON CONFLICT(userid) DO UPDATE SET email = excluded.email, category = excluded.category, " +
						"status = excluded.status, notified_time = excluded.notified_time, list_id = excluded.list_id, " +
						"mails_sent = 0, last_mail = 0, bounced_time = NULL, updated_time = CURRENT_TIMESTAMP",
				userId, email, category, STATUS_NOTIFIED, listId);
	}

	public void markMailSent(int userId, int mail) {
		jdbc.update("UPDATE inactive_user_notice SET mails_sent = mails_sent + 1, last_mail = ?, " +
				"updated_time = CURRENT_TIMESTAMP WHERE userid = ?", mail, userId);
	}

	public void markBounced(int userId) {
		jdbc.update("UPDATE inactive_user_notice SET status = ?, bounced_time = CURRENT_TIMESTAMP, " +
				"updated_time = CURRENT_TIMESTAMP WHERE userid = ?", STATUS_BOUNCED, userId);
	}

	public void markDeleted(int userId) {
		jdbc.update("UPDATE inactive_user_notice SET status = ?, deleted_time = CURRENT_TIMESTAMP, " +
				"updated_time = CURRENT_TIMESTAMP WHERE userid = ?", STATUS_DELETED, userId);
	}

	public void delete(int userId) {
		jdbc.update("DELETE FROM inactive_user_notice WHERE userid = ?", userId);
	}

	public Optional<UserList> findOpenList() {
		return jdbc.query("SELECT * FROM inactive_user_list WHERE next_step <> ? ORDER BY id DESC LIMIT 1",
				LIST_MAPPER, LIST_DONE).stream().findFirst();
	}

	public UserList createList(LocalDate deletionDate, String nextStep) {
		KeyHolder key = new GeneratedKeyHolder();
		jdbc.update(con -> {
			PreparedStatement ps = con.prepareStatement("INSERT INTO inactive_user_list(deletion_date, next_step, " +
					"created_time, updated_time) VALUES (?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
					Statement.RETURN_GENERATED_KEYS);
			ps.setString(1, deletionDate.toString());
			ps.setString(2, nextStep);
			return ps;
		}, key);
		return new UserList(key.getKey().intValue(), deletionDate, nextStep);
	}

	public void setNextStep(int listId, String nextStep) {
		jdbc.update("UPDATE inactive_user_list SET next_step = ?, updated_time = CURRENT_TIMESTAMP WHERE id = ?",
				nextStep, listId);
	}

	public void setDeletionDate(int listId, LocalDate deletionDate) {
		jdbc.update("UPDATE inactive_user_list SET deletion_date = ?, updated_time = CURRENT_TIMESTAMP WHERE id = ?",
				deletionDate.toString(), listId);
	}

	private static final RowMapper<Notice> MAPPER = (rs, n) -> new Notice(
			rs.getInt("userid"), rs.getString("email"), rs.getString("category"), rs.getString("status"),
			ts(rs, "notified_time"), ts(rs, "deleted_time"),
			intOrNull(rs, "list_id"), rs.getInt("mails_sent"), rs.getInt("last_mail"), ts(rs, "bounced_time"));

	private static final RowMapper<UserList> LIST_MAPPER = (rs, n) -> new UserList(
			rs.getInt("id"), LocalDate.parse(rs.getString("deletion_date")), rs.getString("next_step"));

	private static LocalDateTime ts(ResultSet rs, String column) throws SQLException {
		Timestamp ts = rs.getTimestamp(column);
		return ts == null ? null : ts.toLocalDateTime();
	}

	private static Integer intOrNull(ResultSet rs, String column) throws SQLException {
		int value = rs.getInt(column);
		return rs.wasNull() ? null : value;
	}
}
