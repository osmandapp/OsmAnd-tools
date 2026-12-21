package net.osmand.server.api.turnlanes;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import javax.sql.DataSource;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;

import jakarta.annotation.PreDestroy;
import net.osmand.data.LatLon;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Dataset;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run;
import net.osmand.util.Algorithms;

/**
 * What the services of /admin/turn-lanes share: turn-lanes.db, the long jobs and how things are written. The stages are
 * {@link TurnLanesGenService}, {@link TurnLanesRunService} and {@link TurnLanesAssessmentService}.
 * <p>
 * A wrong request is an IllegalArgumentException, one the state of the data does not allow an IllegalStateException.
 */
public abstract class TurnLanesBaseService {

	protected final Log log = LogFactory.getLog(getClass());

	protected static final Gson GSON = new GsonBuilder().disableHtmlEscaping().create();

	/** one job at a time for all the services: generating and driving hold whole maps in memory */
	private static final ExecutorService EXECUTOR = Executors.newSingleThreadExecutor(r -> {
		Thread t = new Thread(r, "turn-lanes");
		t.setDaemon(true);
		return t;
	});

	@Autowired
	protected TurnLanesDatasetRepository datasets;

	@Autowired
	protected TurnLanesRunRepository runs;

	@Autowired
	protected TurnLanesAssessmentRepository assessments;

	/** branch, commit and date of the android checkout the server is built from */
	@Value("${git.android.format:}")
	private String androidBuild;

	protected TransactionTemplate tx;

	/** queued or running, by the id of what they fill */
	private final Map<Long, Job> jobs = new ConcurrentHashMap<>();

	/** a transaction manager bean would compete with the ones of the other databases */
	@Autowired
	public void setDataSource(@Qualifier("turnLanesDataSource") DataSource ds) {
		tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
	}

	@PreDestroy
	public void shutdown() {
		jobs.values().forEach(Job::cancel);
	}

	// ---------------------------------------------------------------- jobs

	protected static class Job {
		private volatile boolean cancelled;
		/** what is going on, for the page; null when the progress says it */
		protected volatile String phase;
		/** what a cancel has to stop besides the flag */
		protected volatile Runnable onCancel;

		boolean isCancelled() {
			return cancelled;
		}

		void cancel() {
			cancelled = true;
			Runnable r = onCancel;
			if (r != null) {
				r.run();
			}
		}
	}

	protected interface Work {
		/** @return a warning to keep with what is done, or null */
		String run(Job job) throws Exception;
	}

	protected interface StatusSink {
		void set(long id, Status status, String error);
	}

	/** runs the work after the ones queued before it, and keeps its status in the database */
	protected void submit(long id, StatusSink sink, Work work) {
		Job job = new Job();
		job.phase = "Queued";
		jobs.put(id, job);
		EXECUTOR.submit(() -> {
			try {
				String warning = null;
				if (!job.cancelled) {
					job.phase = null;
					sink.set(id, Status.RUNNING, null);
					warning = work.run(job);
				}
				sink.set(id, job.cancelled ? Status.CANCELLED : Status.DONE, warning);
			} catch (Throwable e) {
				if (!job.cancelled) {
					log.error("Turn-lanes job " + id + " failed", e);
				}
				String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
				sink.set(id, job.cancelled ? Status.CANCELLED : Status.FAILED, job.cancelled ? null : message);
			} finally {
				jobs.remove(id);
			}
		});
	}

	/** false when it is not queued or running */
	public boolean cancel(long id) {
		Job job = jobs.get(id);
		if (job != null) {
			job.cancel();
		}
		return job != null;
	}

	protected boolean isActive(long id) {
		return jobs.containsKey(id);
	}

	protected String phase(long id) {
		Job job = jobs.get(id);
		return job == null ? null : job.phase;
	}

	// ---------------------------------------------------------------- what is asked for

	public Dataset getDataset(long id) {
		Dataset d = found(datasets.find(id), "dataset", id);
		d.phase = phase(id);
		return d;
	}

	public Run getRun(long id) {
		Run run = found(runs.find(id), "run", id);
		run.phase = phase(id);
		return run;
	}

	protected static <T> T found(Optional<T> o, String what, Object id) {
		return o.orElseThrow(() -> new IllegalArgumentException("No " + what + " " + id));
	}

	/** step.context of every step of a trip, in order */
	protected static List<JsonObject> contexts(List<Step> trip) {
		return trip.stream().map(s -> GSON.fromJson(s.context(), JsonObject.class)).toList();
	}

	/** {branch, commit} of the android code this server routes with, "" for what is not known */
	public String[] serverBuild() {
		String[] git = androidBuild.trim().split(" ");
		String system = System.getenv("SYSTEM_BRANCH");
		return new String[] {!Algorithms.isEmpty(system) ? system : git[0], git.length > 1 ? git[1] : ""};
	}

	// ---------------------------------------------------------------- how things are written

	public static String latLon(LatLon p) {
		return String.format(Locale.ROOT, "%.6f, %.6f", p.getLatitude(), p.getLongitude());
	}

	/** an instruction as one string, "[MUTE] TL:+TL|C"; "" when there is none */
	public static String instruction(String turn, String lanes, boolean mute) {
		return turn == null ? "" : (mute ? "[MUTE] " : "") + turn + (lanes == null ? "" : ":" + lanes);
	}

	protected static String text(String s) {
		return s == null ? "" : s.trim();
	}

	protected static void check(boolean ok, String message) {
		if (!ok) {
			throw new IllegalArgumentException(message);
		}
	}

	protected static void checkState(boolean ok, String message) {
		if (!ok) {
			throw new IllegalStateException(message);
		}
	}

	protected static class CancelledException extends IOException {
		CancelledException() {
			super("Cancelled");
		}
	}
}
