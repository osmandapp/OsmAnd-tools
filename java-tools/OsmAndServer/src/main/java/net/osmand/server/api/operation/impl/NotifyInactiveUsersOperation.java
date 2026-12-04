package net.osmand.server.api.operation.impl;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.springframework.stereotype.Component;

import net.osmand.mailsender.EmailSenderTemplate;
import net.osmand.server.api.operation.AdminOperation;
import net.osmand.server.api.operation.ExtraParamsOperation;
import net.osmand.server.api.operation.InactiveUserNoticeRepository;
import net.osmand.server.api.operation.InactiveUserNoticeRepository.Notice;
import net.osmand.server.api.operation.InactiveUserNoticeRepository.Cycle;
import net.osmand.server.api.operation.OperationContext;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.api.services.EmailRegistryService;
import net.osmand.server.api.services.EmailSenderService;
import net.osmand.server.api.services.ShareFileService;
import net.osmand.server.api.services.StorageService;
import net.osmand.server.api.services.UserSubscriptionService;
import net.osmand.server.api.services.UserdataService;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;

/** One list of free-inactive users at a time; a run does the step that is due today. */
@Component
@AdminOperation(name = "notify-inactive-users")
public class NotifyInactiveUsersOperation extends AbstractFileFixOperation implements ExtraParamsOperation {

	public record Extra(Boolean deleteUndelivered) {
	}

	public static final String PARAM_TEST_RUN = "testRun";
	public static final String PARAM_USER_ID = "userId";
	public static final String PARAM_USERS_FROM = "usersFrom";
	public static final String PARAM_USERS_PERCENT = "usersPercent";
	public static final String PARAM_DELETE_UNDELIVERED = "deleteUndelivered";

	public record NextStep(String step, LocalDate date) {
		public boolean isDue() {
			return !today().isBefore(date);
		}
	}

	private static final long YEAR_MS = 365L * 86400000L;
	private static final long TWO_YEARS_MS = 2 * YEAR_MS;

	private static final int UNDELIVERED_RETRY_MONTHS = 6;
	private static final int MAILS_PER_LIST = Step.MAIL_3.mail;

	private static final String SQL_STATE_CONNECTION = "08";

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
			return this == DELETE ? InactiveUserNoticeRepository.CYCLE_DONE : values()[ordinal() + 1].name();
		}
	}

	private record InactiveUser(CloudUser user, boolean hadPro, String lang, List<UserFileNoData> files) {
	}

	private final UserBatchReader users;
	private final CloudUsersRepository usersRepository;
	private final CloudUserDevicesRepository devicesRepository;
	private final UserSubscriptionService userSubService;
	private final InactiveUserNoticeRepository noticeRepository;
	private final EmailSenderService emailSender;
	private final ShareFileService shareFileService;
	private final EmailRegistryService emailRegistry;

	public NotifyInactiveUsersOperation(CloudUsersRepository usersRepository, CloudUserFilesRepository filesRepository,
	                                    UserdataService userdataService, StorageService storageService,
	                                    CloudUserDevicesRepository devicesRepository, UserSubscriptionService userSubService,
	                                    InactiveUserNoticeRepository noticeRepository, EmailSenderService emailSender,
	                                    ShareFileService shareFileService, EmailRegistryService emailRegistry) {
		super(usersRepository, filesRepository, userdataService, storageService);
		this.users = new UserBatchReader(usersRepository);
		this.usersRepository = usersRepository;
		this.devicesRepository = devicesRepository;
		this.userSubService = userSubService;
		this.noticeRepository = noticeRepository;
		this.emailSender = emailSender;
		this.shareFileService = shareFileService;
		this.emailRegistry = emailRegistry;
	}

	@Override
	public Class<?> extraParamsType() {
		return Extra.class;
	}

	@Override
	public Object run(Params params, OperationContext ctx) {
		boolean test = isTest(params);
		boolean undeliveredRun = ctx.getExtraParams() instanceof Extra e && Boolean.TRUE.equals(e.deleteUndelivered());
		Result result = new Result(test, undeliveredRun);
		ctx.setResultSupplier(result::toResult);
		if (undeliveredRun) {
			deleteUndelivered(params, ctx, result);
			return result.toResult();
		}
		if (!test && isPartial(params)) {
			throw new IllegalArgumentException("A non-test run must cover all users");
		}
		LocalDate today = today();

		Cycle cycle = noticeRepository.findOpenCycle().orElse(null);
		if (cycle == null) {
			LocalDate deletionDate = today.plusDays(Step.MAIL_1.daysBefore);
			cycle = test ? new Cycle(null, deletionDate, Step.COLLECT.name())
					: noticeRepository.createCycle(deletionDate, Step.COLLECT.name());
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
			doStep(noticeRepository.findOpenCycle().orElseThrow(), Step.MAIL_1, today, params, ctx, result);
		}
		return result.toResult();
	}

	public NextStep nextStep() {
		return noticeRepository.findOpenCycle()
				.map(cycle -> new NextStep(cycle.nextStep(), dueDate(cycle, Step.valueOf(cycle.nextStep()))))
				.orElseGet(() -> new NextStep(Step.COLLECT.name(), today()));
	}

	private static LocalDate today() {
		return LocalDate.now(ZoneOffset.UTC);
	}

	private static LocalDate dueDate(Cycle cycle, Step step) {
		return cycle.deletionDate().minusDays(step.daysBefore);
	}

	private static boolean isPartial(Params params) {
		return params.userId() != null
				|| (params.usersFrom() != null && params.usersFrom() > 0)
				|| (params.usersPercent() != null && params.usersPercent() < 100);
	}

	private boolean doStep(Cycle cycle, Step step, LocalDate today, Params params, OperationContext ctx,
	                       Result result) {
		boolean test = isTest(params);
		boolean late = step.isMail() && today.isAfter(dueDate(cycle, step));
		LocalDate deletionDate = late ? today.plusDays(step.daysBefore) : cycle.deletionDate();
		if (late && !test) {
			noticeRepository.setDeletionDate(cycle.id(), deletionDate);
		}
		result.steps.add(step.name());
		result.deletionDate = deletionDate;
		if (step == Step.COLLECT) {
			for (Notice notice : noticeRepository.findAll()) {
				if (usersRepository.findById(notice.userid()) == null) {
					drop(notice, test, result);
				}
			}
			forEachWithProgress(params, sampleUsers(params, ctx), ctx, userId ->
					catchUserError(userId, result, () -> collectUser(userId, cycle.id(), test, result)));
		} else {
			Set<String> blocked = step == Step.DELETE ? emailRegistry.getBlockedEmails() : Set.of();
			forEachWithProgress(params, filterUser(params, noticeRepository.findListed(cycle.id())), ctx,
					notice -> catchUserError(notice.userid(), result,
							() -> checkListedUser(notice, step, deletionDate, blocked, test, result)));
		}
		if (test || ctx.isCancelled()) {
			return false;
		}
		if (step.isMail() && result.mailed.size() == 0 && result.mailedBefore.size() == 0
				&& result.notMailed.size() > 0) {
			throw new IllegalStateException("No " + step + " email was accepted by the mail server");
		}
		noticeRepository.setNextStep(cycle.id(), step.next());
		return true;
	}

	private <T> void forEachWithProgress(Params params, List<T> items, OperationContext ctx, Consumer<T> action) {
		int total = items.size();
		AtomicInteger done = new AtomicInteger();
		ctx.setProgress(0, total);
		forEach(clampThreads(params.threads()), items, ctx, item -> {
			action.accept(item);
			ctx.setProgress(done.incrementAndGet(), total);
		});
	}

	private List<Integer> sampleUsers(Params params, OperationContext ctx) {
		if (params.userId() != null) {
			return List.of(params.userId());
		}
		int total = users.total();
		int from = params.usersFrom() == null ? 0 : Math.max(0, params.usersFrom());
		return users.sample(total, UserBatchReader.limit(total, params.usersPercent()), from, ctx);
	}

	private void collectUser(int userId, Integer cycleId, boolean test, Result result) {
		result.users.incrementAndGet();
		Notice notice = noticeRepository.find(userId).orElse(null);
		InactiveUser inactive = findInactive(userId);
		if (inactive == null) {
			if (notice != null) {
				drop(notice, test, result);
			}
			return;
		}
		if (notice != null && InactiveUserNoticeRepository.STATUS_DELETED.equals(notice.status())) {
			result.skippedDeleted.add(notice.category(), userId);
			return;
		}
		if (notice != null && isUndeliveredRecently(notice)) {
			result.skippedUndelivered.add(notice.category(), userId);
			return;
		}
		if (inactive.files().isEmpty()) {
			result.skippedNoFiles.incrementAndGet();
			return;
		}
		String category = inactive.hadPro() ? InactiveUserNoticeRepository.CATEGORY_HAD_PRO
				: InactiveUserNoticeRepository.CATEGORY_NEVER_PRO;
		result.listed.add(category, userId);
		if (!test) {
			noticeRepository.addToList(userId, inactive.user().email, category, cycleId);
		}
	}

	private void checkListedUser(Notice notice, Step step, LocalDate deletionDate, Set<String> blocked,
	                             boolean test, Result result) {
		InactiveUser inactive = recheck(notice, test, result);
		if (inactive == null) {
			return;
		}
		if (step == Step.DELETE) {
			deleteIfDelivered(notice, inactive, blocked, test, result);
		} else if (notice.lastMail() >= step.mail) {
			result.mailedBefore.add(notice.category(), notice.userid());
		} else if (test) {
			result.toMail.add(notice.category(), notice.userid());
		} else {
			sendMail(notice, inactive, step, deletionDate, result);
		}
	}

	private void sendMail(Notice notice, InactiveUser inactive, Step step, LocalDate deletionDate, Result result) {
		if (!emailSender.sendCloudInactiveEmail(inactive.user().email, inactive.lang(), notice.category(),
				deletionDate)) {
			result.notMailed.add(notice.category(), notice.userid());
			return;
		}
		noticeRepository.markMailSent(notice.userid(), step.mail);
		result.mailed.add(notice.category(), notice.userid());
	}

	private void deleteUndelivered(Params params, OperationContext ctx, Result result) {
		boolean test = isTest(params);
		result.steps.add("DELETE_UNDELIVERED");
		forEachWithProgress(params, filterUser(params, noticeRepository.findUndelivered()), ctx, notice ->
				catchUserError(notice.userid(), result, () -> {
					InactiveUser inactive = recheck(notice, test, result);
					if (inactive != null) {
						deleteFiles(notice, inactive, test, result);
					}
				}));
	}

	private static List<Notice> filterUser(Params params, List<Notice> notices) {
		return params.userId() == null ? notices
				: notices.stream().filter(notice -> notice.userid() == params.userId()).toList();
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
						&& sql.getSQLState() != null && sql.getSQLState().startsWith(SQL_STATE_CONNECTION)));
	}

	private InactiveUser recheck(Notice notice, boolean test, Result result) {
		result.checked.incrementAndGet();
		InactiveUser inactive = findInactive(notice.userid());
		if (inactive == null || inactive.files().isEmpty()) {
			drop(notice, test, result);
			return null;
		}
		return inactive;
	}

	private void deleteIfDelivered(Notice notice, InactiveUser inactive, Set<String> blocked, boolean test,
	                               Result result) {
		int userId = notice.userid();
		if (notice.mailsSent() < MAILS_PER_LIST
				|| blocked.contains(EmailSenderTemplate.trimLowerCaseEmail(inactive.user().email))) {
			result.undelivered.add(notice.category(), userId);
			if (!test) {
				noticeRepository.markUndelivered(userId);
			}
			return;
		}
		deleteFiles(notice, inactive, test, result);
	}

	private void deleteFiles(Notice notice, InactiveUser inactive, boolean test, Result result) {
		int userId = notice.userid();
		if (test) {
			result.toDelete.add(notice.category(), userId);
			return;
		}
		shareFileService.deleteAllShareFiles(userId);
		for (UserFileNoData f : inactive.files()) {
			filesRepository.findById(f.id).ifPresent(file ->
					userdataService.deleteFileVersion(null, userId, file.name, file.type, file));
		}
		noticeRepository.markDeleted(userId);
		result.deleted.add(notice.category(), userId);
	}

	private void drop(Notice notice, boolean test, Result result) {
		result.dropped.add(notice.category(), notice.userid());
		if (!test) {
			noticeRepository.delete(notice.userid());
		}
	}

	private static boolean isUndeliveredRecently(Notice notice) {
		return InactiveUserNoticeRepository.STATUS_UNDELIVERED.equals(notice.status())
				&& notice.undeliveredTime() != null
				&& LocalDateTime.now(ZoneOffset.UTC)
						.isBefore(notice.undeliveredTime().plusMonths(UNDELIVERED_RETRY_MONTHS));
	}

	private InactiveUser findInactive(int userId) {
		CloudUser user = usersRepository.findById(userId);
		if (user == null) {
			return null;
		}
		long now = System.currentTimeMillis();
		List<CloudUserDevice> devices = devicesRepository.findByUserid(userId);
		if (now - lastDeviceSync(devices) <= TWO_YEARS_MS) {
			return null;
		}
		long proExpiry = userSubService.latestProExpiry(user);
		if (!freeOver2Years(user, now, proExpiry)) {
			return null;
		}
		UserFilesResults res = userdataService.generateFiles(userId, null, true, false, null);
		if (now - lastFileActivity(res) <= YEAR_MS) {
			return null;
		}
		return new InactiveUser(user, proExpiry > 0, EmailSenderService.getLatestUserLang(devices), res.allFiles);
	}

	private boolean freeOver2Years(CloudUser user, long now, long proExpiry) {
		if (proExpiry > 0) {
			return now - proExpiry > TWO_YEARS_MS;
		}
		return user.regTime != null && now - user.regTime.getTime() > TWO_YEARS_MS;
	}

	private static long lastFileActivity(UserFilesResults res) {
		long last = 0;
		for (UserFileNoData f : res.allFiles) {
			last = Math.max(last, f.updatetimems);
		}
		return last;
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

	@Override
	protected boolean fix(UserFile file, Params params) {
		throw new UnsupportedOperationException("notify-inactive-users scans in run()");
	}

	private static final class UserLists {
		final List<String> hadPro = Collections.synchronizedList(new ArrayList<>());
		final List<String> neverPro = Collections.synchronizedList(new ArrayList<>());

		void add(String category, int userId) {
			(InactiveUserNoticeRepository.CATEGORY_HAD_PRO.equals(category) ? hadPro : neverPro)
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
		final UserLists toMail = new UserLists();
		final UserLists mailed = new UserLists();
		final UserLists notMailed = new UserLists();
		final UserLists mailedBefore = new UserLists();
		final UserLists toDelete = new UserLists();
		final UserLists undelivered = new UserLists();
		final UserLists deleted = new UserLists();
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
			if (testRun) {
				toDelete.putTo(r, "toDelete");
			} else {
				deleted.putTo(r, "deleted");
			}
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
			if (testRun) {
				toMail.putTo(r, "toMail");
			} else {
				mailed.putTo(r, "mailed");
				notMailed.putTo(r, "notMailed");
			}
			mailedBefore.putTo(r, "mailedBefore");
			undelivered.putTo(r, "undelivered");
		}
	}
}
