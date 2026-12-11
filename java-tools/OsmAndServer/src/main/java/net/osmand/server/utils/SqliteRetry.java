package net.osmand.server.utils;

import java.util.function.Supplier;

import org.springframework.jdbc.core.JdbcTemplate;

public class SqliteRetry {

	private static final int LOCKED_RETRIES = 10;

	public static <T> T retryWhileLocked(Supplier<T> call) {
		for (int attempt = 1; ; attempt++) {
			try {
				return call.get();
			} catch (RuntimeException e) {
				if (!isLocked(e) || attempt >= LOCKED_RETRIES) {
					throw e;
				}
				try {
					Thread.sleep(100L * attempt);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					throw e;
				}
			}
		}
	}

	public static void update(JdbcTemplate jdbc, String sql, Object... args) {
		retryWhileLocked(() -> jdbc.update(sql, args));
	}

	private static boolean isLocked(Throwable e) {
		for (Throwable t = e; t != null; t = t.getCause()) {
			String m = t.getMessage();
			if (m != null && (m.contains("SQLITE_BUSY") || m.contains("database is locked"))) {
				return true;
			}
		}
		return false;
	}
}
