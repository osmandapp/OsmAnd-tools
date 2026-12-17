package net.osmand.server.api.operation.impl;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.IntSupplier;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.stereotype.Component;

import net.osmand.mailsender.EmailSenderTemplate;
import net.osmand.server.api.operation.AdminOperation;
import net.osmand.server.api.operation.InactiveUserCleanupRepository;
import net.osmand.server.api.operation.InactiveUserCleanupRepository.CleanupUser;
import net.osmand.server.api.operation.InactiveUserCleanupRepository.Cycle;
import net.osmand.server.api.operation.OperationContext;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.api.services.EmailRegistryService;
import net.osmand.server.api.services.EmailSenderService;
import net.osmand.server.api.services.ShareFileService;
import net.osmand.server.api.services.UserSubscriptionService;
import net.osmand.server.api.services.UserdataService;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;

/** One list of free-inactive users at a time; a run does the step that is due today. */
@Component
@AdminOperation(name = "notify-inactive-users")
public class NotifyInactiveUsersOperation extends AbstractParallelOperation<NotifyInactiveUsersOperation.Params> {

	public record Params(Boolean testRun, Boolean deleteUndelivered, Integer threads) {
	}

	public static final String PARAM_TEST_RUN = "testRun";
	public static final String PARAM_DELETE_UNDELIVERED = "deleteUndelivered";
	public static final String PARAM_THREADS = "threads";

	public record NextStep(String step, LocalDate date) {
		public boolean isDue() {
			return !today().isBefore(date);
		}
	}

	private static final long INACTIVE_PERIOD_MS = 2 * 365L * 86400000L;

	private static final int UNDELIVERED_RETRY_MONTHS = 6;
	private static final int MAILS_PER_CYCLE = Step.MAIL_3.mail;

	// SQLSTATE class of a lost DB connection, for example 08001 (cannot connect) or 08006 (connection failed).
	private static final String SQL_STATE_CONNECTION_CLASS = "08";

	private enum Step {
		COLLECT(60, 0), MAIL_1(60, 1), MAIL_2(30, 2), MAIL_3(10, 3), DELETE(0, 0);

		final int daysBefore;
		final int mail;

		Step(int daysBefore, int mail) {
			this.daysBefore = daysBefore;
			this.mail = mail;
		}

		boolean isMail() {
			return mail > 0;
		}

		String next() {
			return this == DELETE ? InactiveUserCleanupRepository.CYCLE_DONE : values()[ordinal() + 1].name();
		}
	}

	private record InactiveUser(CloudUser user, boolean hadPro, String lang, List<UserFileNoData> files) {
	}

	private final UserBatchReader users;
	private final CloudUsersRepository usersRepository;
	private final CloudUserFilesRepository filesRepository;
	private final UserdataService userdataService;
	private final CloudUserDevicesRepository devicesRepository;
	private final UserSubscriptionService userSubService;
	private final InactiveUserCleanupRepository cleanupRepository;
	private final EmailSenderService emailSender;
	private final ShareFileService shareFileService;
	private final EmailRegistryService emailRegistry;
	private final Object mailLock = new Object();

	public NotifyInactiveUsersOperation(CloudUsersRepository usersRepository, CloudUserFilesRepository filesRepository,
	                                    UserdataService userdataService, CloudUserDevicesRepository devicesRepository,
	                                    UserSubscriptionService userSubService,
	                                    InactiveUserCleanupRepository cleanupRepository, EmailSenderService emailSender,
	                                    ShareFileService shareFileService, EmailRegistryService emailRegistry) {
		this.users = new UserBatchReader(usersRepository);
		this.usersRepository = usersRepository;
		this.filesRepository = filesRepository;
		this.userdataService = userdataService;
		this.devicesRepository = devicesRepository;
		this.userSubService = userSubService;
		this.cleanupRepository = cleanupRepository;
		this.emailSender = emailSender;
		this.shareFileService = shareFileService;
		this.emailRegistry = emailRegistry;
	}

	@Override
	public Object run(Params params, OperationContext ctx) {
		boolean test = isTest(params);
		boolean undeliveredRun = Boolean.TRUE.equals(params.deleteUndelivered());
		Result result = new Result(test, undeliveredRun);
		ctx.setResultSupplier(result::toResult);
		if (undeliveredRun) {
			deleteUndelivered(params, ctx, result);
			return result.toResult();
		}
		LocalDate today = today();

		Cycle cycle = cleanupRepository.findOpenCycle().orElse(null);
		if (cycle == null) {
			LocalDate deletionDate = today.plusDays(Step.MAIL_1.daysBefore);
			cycle = test ? new Cycle(null, deletionDate, Step.COLLECT.name())
					: cleanupRepository.createCycle(deletionDate, Step.COLLECT.name());
		}
		Step step = Step.valueOf(cycle.nextStep());
		LocalDate due = dueDate(cycle, step);
		if (today.isBefore(due)) {
			result.deletionDate = cycle.deletionDate();
			result.nextStep = step + " on " + due;
			return result.toResult();
		}
		boolean saved = doStep(cycle, step, today, params, ctx, result);
		if (saved && step == Step.COLLECT) {
			doStep(cycle, Step.MAIL_1, today, params, ctx, result);
		}
		return result.toResult();
	}

	public NextStep nextStep() {
		return cleanupRepository.findOpenCycle()
				.map(cycle -> new NextStep(cycle.nextStep(), dueDate(cycle, Step.valueOf(cycle.nextStep()))))
				.orElseGet(() -> new NextStep(Step.COLLECT.name(), today()));
	}

	private static LocalDate today() {
		return LocalDate.now(ZoneOffset.UTC);
	}

	private static LocalDate dueDate(Cycle cycle, Step step) {
		return cycle.deletionDate().minusDays(step.daysBefore);
	}

	private static boolean isTest(Params params) {
		return params.testRun() == null || params.testRun();
	}

	private boolean doStep(Cycle cycle, Step step, LocalDate today, Params params, OperationContext ctx,
	                       Result result) {
		boolean test = isTest(params);
		boolean late = step.isMail() && today.isAfter(dueDate(cycle, step));
		LocalDate deletionDate = late ? today.plusDays(step.daysBefore) : cycle.deletionDate();
		if (late && !test) {
			cleanupRepository.setDeletionDate(cycle.id(), deletionDate);
		}
		result.steps.add(step.name());
		result.deletionDate = deletionDate;
		ctx.setProgress(0, 0, step + " preparing");
		if (step == Step.COLLECT) {
			Map<Integer, CleanupUser> cleanupUsers = new HashMap<>();
			for (CleanupUser cleanupUser : cleanupRepository.findAll()) {
				if (usersRepository.findById(cleanupUser.userid()) == null) {
					drop(cleanupUser, test, result);
				} else {
					cleanupUsers.put(cleanupUser.userid(), cleanupUser);
				}
			}
			forEachWithProgress(params, allUserIds(ctx), step + " %d/%d users · %d listed", result.listed::size, ctx,
					userId -> catchUserError(userId, result,
							() -> collectUser(userId, cleanupUsers.get(userId), cycle.id(), test, result)));
		} else {
			Set<String> blocked = step == Step.DELETE ? emailRegistry.getUndeliveredEmails() : Set.of();
			String progressFormat = step + " %d/%d listed users · %d " + (step.isMail() ? "emailed" : "deleted");
			UserLists found = step.isMail() ? result.mail : result.delete;
			forEachWithProgress(params, cleanupRepository.findListed(cycle.id()), progressFormat, found::size, ctx,
					cleanupUser -> catchUserError(cleanupUser.userid(), result,
							() -> checkListedUser(cleanupUser, step, deletionDate, blocked, test, ctx, result)));
		}
		if (test || ctx.isCancelled()) {
			return false;
		}
		if (step.isMail() && result.mail.size() == 0 && result.mailedBefore.size() == 0
				&& result.notMailed.size() > 0) {
			throw new IllegalStateException("No " + step + " email was accepted by the mail server");
		}
		cleanupRepository.setNextStep(cycle.id(), step.next());
		return true;
	}

	private <T> void forEachWithProgress(Params params, List<T> items, String progressFormat, IntSupplier found,
	                                     OperationContext ctx, Consumer<T> action) {
		int total = items.size();
		AtomicInteger done = new AtomicInteger();
		ctx.setProgress(0, total, String.format(progressFormat, 0, total, found.getAsInt()));
		forEach(clampThreads(params.threads()), items, ctx, item -> {
			action.accept(item);
			int d = done.incrementAndGet();
			ctx.setProgress(d, total, String.format(progressFormat, d, total, found.getAsInt()));
		});
	}

	private List<Integer> allUserIds(OperationContext ctx) {
		int total = users.total();
		return users.sample(total, total, 0, ctx);
	}

	private void collectUser(int userId, CleanupUser cleanupUser, Integer cycleId, boolean test, Result result) {
		result.users.incrementAndGet();
		InactiveUser inactive = findInactive(userId);
		if (inactive == null) {
			if (cleanupUser != null) {
				drop(cleanupUser, test, result);
			}
			return;
		}
		if (cleanupUser != null && InactiveUserCleanupRepository.STATUS_DELETED.equals(cleanupUser.status())) {
			result.skippedDeleted.add(cleanupUser.category(), userId);
			return;
		}
		if (cleanupUser != null && isUndeliveredRecently(cleanupUser)) {
			result.skippedUndelivered.add(cleanupUser.category(), userId);
			return;
		}
		if (inactive.files().isEmpty()) {
			result.skippedNoFiles.incrementAndGet();
			return;
		}
		String category = inactive.hadPro() ? InactiveUserCleanupRepository.CATEGORY_HAD_PRO
				: InactiveUserCleanupRepository.CATEGORY_NEVER_PRO;
		result.listed.add(category, userId);
		if (!test) {
			cleanupRepository.addToList(userId, category, cycleId);
		}
	}

	private void checkListedUser(CleanupUser cleanupUser, Step step, LocalDate deletionDate, Set<String> blocked,
	                             boolean test, OperationContext ctx, Result result) {
		InactiveUser inactive = recheck(cleanupUser, test, result);
		if (inactive == null) {
			return;
		}
		if (step == Step.DELETE) {
			deleteIfDelivered(cleanupUser, inactive, blocked, test, result);
		} else if (cleanupUser.lastMail() >= step.mail) {
			result.mailedBefore.add(cleanupUser.category(), cleanupUser.userid());
		} else if (test) {
			result.mail.add(cleanupUser.category(), cleanupUser.userid());
		} else {
			sendMail(cleanupUser, inactive, step, deletionDate, ctx, result);
		}
	}

	private void sendMail(CleanupUser cleanupUser, InactiveUser inactive, Step step, LocalDate deletionDate,
	                      OperationContext ctx, Result result) {
		boolean sent;
		synchronized (mailLock) {
			if (ctx.isCancelled()) {
				return;
			}
			sent = emailSender.sendCloudInactiveEmail(inactive.user().email, inactive.lang(), cleanupUser.category(),
					deletionDate);
		}
		if (!sent) {
			result.notMailed.add(cleanupUser.category(), cleanupUser.userid());
			return;
		}
		cleanupRepository.markMailSent(cleanupUser.userid(), step.mail);
		result.mail.add(cleanupUser.category(), cleanupUser.userid());
	}

	private void deleteUndelivered(Params params, OperationContext ctx, Result result) {
		boolean test = isTest(params);
		result.steps.add("DELETE_UNDELIVERED");
		forEachWithProgress(params, cleanupRepository.findUndelivered(),
				"DELETE_UNDELIVERED %d/%d undelivered users · %d deleted", result.delete::size, ctx, cleanupUser ->
				catchUserError(cleanupUser.userid(), result, () -> {
					InactiveUser inactive = recheck(cleanupUser, test, result);
					if (inactive != null) {
						deleteFiles(cleanupUser, inactive, test, result);
					}
				}));
	}

	private static void catchUserError(int userId, Result result, Runnable action) {
		try {
			action.run();
		} catch (RuntimeException e) {
			if (isConnectionError(e)) {
				throw e;
			}
			result.failed.add(Map.of("userid", userId, "error", String.valueOf(e.getMessage())));
		}
	}

	private static boolean isConnectionError(Throwable e) {
		return ExceptionUtils.getThrowableList(e).stream().anyMatch(cause ->
				cause instanceof SQLTransientConnectionException || (cause instanceof SQLException sql
						&& sql.getSQLState() != null && sql.getSQLState().startsWith(SQL_STATE_CONNECTION_CLASS)));
	}

	private InactiveUser recheck(CleanupUser cleanupUser, boolean test, Result result) {
		result.checked.incrementAndGet();
		InactiveUser inactive = findInactive(cleanupUser.userid());
		if (inactive == null || inactive.files().isEmpty()) {
			drop(cleanupUser, test, result);
			return null;
		}
		return inactive;
	}

	private void deleteIfDelivered(CleanupUser cleanupUser, InactiveUser inactive, Set<String> blocked, boolean test,
	                               Result result) {
		int userId = cleanupUser.userid();
		if (cleanupUser.mailsSent() < MAILS_PER_CYCLE
				|| blocked.contains(EmailSenderTemplate.trimLowerCaseEmail(inactive.user().email))) {
			result.undelivered.add(cleanupUser.category(), userId);
			if (!test) {
				cleanupRepository.markUndelivered(userId);
			}
			return;
		}
		deleteFiles(cleanupUser, inactive, test, result);
	}

	private void deleteFiles(CleanupUser cleanupUser, InactiveUser inactive, boolean test, Result result) {
		int userId = cleanupUser.userid();
		if (!test) {
			shareFileService.deleteAllShareFiles(userId);
			for (UserFileNoData f : inactive.files()) {
				filesRepository.findById(f.id).ifPresent(file ->
						userdataService.deleteFileVersion(null, userId, file.name, file.type, file));
			}
			cleanupRepository.markDeleted(userId);
		}
		result.delete.add(cleanupUser.category(), userId);
	}

	private void drop(CleanupUser cleanupUser, boolean test, Result result) {
		result.dropped.add(cleanupUser.category(), cleanupUser.userid());
		if (!test) {
			cleanupRepository.delete(cleanupUser.userid());
		}
	}

	private static boolean isUndeliveredRecently(CleanupUser cleanupUser) {
		return InactiveUserCleanupRepository.STATUS_UNDELIVERED.equals(cleanupUser.status())
				&& cleanupUser.undeliveredTime() != null
				&& LocalDateTime.now(ZoneOffset.UTC)
						.isBefore(cleanupUser.undeliveredTime().plusMonths(UNDELIVERED_RETRY_MONTHS));
	}

	private InactiveUser findInactive(int userId) {
		CloudUser user = usersRepository.findById(userId);
		if (user == null) {
			return null;
		}
		long now = System.currentTimeMillis();
		List<CloudUserDevice> devices = devicesRepository.findByUserid(userId);
		if (!olderThanInactivePeriod(lastDeviceSync(devices), now)) {
			return null;
		}
		long proExpiry = userSubService.latestProExpiry(user);
		if (proExpiry > 0 && !olderThanInactivePeriod(proExpiry, now)) {
			return null;
		}
		UserFilesResults res = userdataService.generateFiles(userId, null, true, false, null);
		if (!olderThanInactivePeriod(lastFileActivity(res), now)) {
			return null;
		}
		return new InactiveUser(user, proExpiry > 0, EmailSenderService.getLatestUserLang(devices), res.allFiles);
	}

	private static boolean olderThanInactivePeriod(long time, long now) {
		return now - time > INACTIVE_PERIOD_MS;
	}

	private static long lastDeviceSync(List<CloudUserDevice> devices) {
		long last = 0;
		for (CloudUserDevice d : devices) {
			if (d.udpatetime != null) {
				last = Math.max(last, d.udpatetime.getTime());
			}
		}
		return last;
	}

	private static long lastFileActivity(UserFilesResults res) {
		long last = 0;
		for (UserFileNoData f : res.allFiles) {
			last = Math.max(last, f.updatetimems);
		}
		return last;
	}

	private static final class UserLists {
		final List<String> hadPro = Collections.synchronizedList(new ArrayList<>());
		final List<String> neverPro = Collections.synchronizedList(new ArrayList<>());

		void add(String category, int userId) {
			(InactiveUserCleanupRepository.CATEGORY_HAD_PRO.equals(category) ? hadPro : neverPro)
					.add(String.valueOf(userId));
		}

		int size() {
			return hadPro.size() + neverPro.size();
		}

		void putTo(Map<String, Object> r, String name) {
			r.put(name + "Count", size());
			if (!hadPro.isEmpty()) {
				r.put(name + "HadPro", String.join(",", new ArrayList<>(hadPro)));
			}
			if (!neverPro.isEmpty()) {
				r.put(name + "NeverPro", String.join(",", new ArrayList<>(neverPro)));
			}
		}
	}

	private static final class Result {
		final boolean testRun;
		final boolean undeliveredRun;
		final List<String> steps = Collections.synchronizedList(new ArrayList<>());
		final UserLists listed = new UserLists();
		final UserLists dropped = new UserLists();
		final UserLists skippedDeleted = new UserLists();
		final UserLists skippedUndelivered = new UserLists();
		final UserLists mail = new UserLists();
		final UserLists notMailed = new UserLists();
		final UserLists mailedBefore = new UserLists();
		final UserLists undelivered = new UserLists();
		final UserLists delete = new UserLists();
		final List<Map<String, Object>> failed = Collections.synchronizedList(new ArrayList<>());
		final AtomicInteger users = new AtomicInteger();
		final AtomicInteger checked = new AtomicInteger();
		final AtomicInteger skippedNoFiles = new AtomicInteger();
		LocalDate deletionDate;
		String nextStep;

		Result(boolean testRun, boolean undeliveredRun) {
			this.testRun = testRun;
			this.undeliveredRun = undeliveredRun;
		}

		Map<String, Object> toResult() {
			Map<String, Object> r = new LinkedHashMap<>();
			r.put("testRun", testRun);
			r.put("steps", String.join(", ", new ArrayList<>(steps)));
			if (deletionDate != null) {
				r.put("deletionDate", deletionDate.toString());
			}
			if (nextStep != null) {
				r.put("nextStep", nextStep);
			}
			r.put("checked", checked.get());
			dropped.putTo(r, "dropped");
			if (!undeliveredRun) {
				putListSteps(r);
			}
			delete.putTo(r, testRun ? "toDelete" : "deleted");
			r.put("failedCount", failed.size());
			if (!failed.isEmpty()) {
				r.put("failed", new ArrayList<>(failed));
			}
			return r;
		}

		private void putListSteps(Map<String, Object> r) {
			r.put("users", users.get());
			listed.putTo(r, "listed");
			skippedDeleted.putTo(r, "skippedDeleted");
			skippedUndelivered.putTo(r, "skippedUndelivered");
			r.put("skippedNoFilesCount", skippedNoFiles.get());
			mail.putTo(r, testRun ? "toMail" : "mailed");
			if (!testRun) {
				notMailed.putTo(r, "notMailed");
			}
			mailedBefore.putTo(r, "mailedBefore");
			undelivered.putTo(r, "undelivered");
		}
	}
}
