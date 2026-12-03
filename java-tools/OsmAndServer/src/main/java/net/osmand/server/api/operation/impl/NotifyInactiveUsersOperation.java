package net.osmand.server.api.operation.impl;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Component;

import net.osmand.server.api.operation.AdminOperation;
import net.osmand.server.api.operation.InactiveUserNoticeRepository;
import net.osmand.server.api.operation.InactiveUserNoticeRepository.Notice;
import net.osmand.server.api.operation.InactiveUserNoticeRepository.UserList;
import net.osmand.server.api.operation.OperationContext;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.api.services.StorageService;
import net.osmand.server.api.services.UserSubscriptionService;
import net.osmand.server.api.services.UserdataService;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;

/** One list of free-inactive users at a time; a run does the step that is due today. */
@Component
@AdminOperation(name = "notify-inactive-users")
public class NotifyInactiveUsersOperation extends AbstractFileFixOperation {

	private static final long YEAR_MS = 365L * 86400000L;
	private static final long TWO_YEARS_MS = 2 * YEAR_MS;

	private static final int BOUNCED_RETRY_MONTHS = 6;

	private enum Step {
		COLLECT(60), MAIL_1(60), MAIL_2(30), MAIL_3(10), DELETE(0);

		final int daysBefore;

		Step(int daysBefore) {
			this.daysBefore = daysBefore;
		}

		boolean isMail() {
			return this != COLLECT && this != DELETE;
		}

		String next() {
			return this == DELETE ? InactiveUserNoticeRepository.LIST_DONE : values()[ordinal() + 1].name();
		}
	}

	private record InactiveUser(CloudUser user, boolean hadPro) {
	}

	private final UserBatchReader users;
	private final CloudUsersRepository usersRepository;
	private final CloudUserDevicesRepository devicesRepository;
	private final UserSubscriptionService userSubService;
	private final InactiveUserNoticeRepository noticeRepository;
	private final Object dbLock = new Object();

	public NotifyInactiveUsersOperation(CloudUsersRepository usersRepository, CloudUserFilesRepository filesRepository,
	                                    UserdataService userdataService, StorageService storageService,
	                                    CloudUserDevicesRepository devicesRepository, UserSubscriptionService userSubService,
	                                    InactiveUserNoticeRepository noticeRepository) {
		super(usersRepository, filesRepository, userdataService, storageService);
		this.users = new UserBatchReader(usersRepository);
		this.usersRepository = usersRepository;
		this.devicesRepository = devicesRepository;
		this.userSubService = userSubService;
		this.noticeRepository = noticeRepository;
	}

	@Override
	public Object run(Params params, OperationContext ctx) {
		boolean test = isTest(params);
		Result result = new Result(test);
		ctx.setResultSupplier(result::toResult);
		if (!test && isPartial(params)) {
			throw new IllegalArgumentException("A non-test run must cover all users");
		}
		LocalDate today = LocalDate.now(ZoneOffset.UTC);

		UserList list = noticeRepository.findOpenList().orElse(null);
		if (list == null) {
			LocalDate deletionDate = today.plusDays(Step.MAIL_1.daysBefore);
			list = test ? new UserList(null, deletionDate, Step.COLLECT.name())
					: noticeRepository.createList(deletionDate, Step.COLLECT.name());
		}
		Step step = Step.valueOf(list.nextStep());
		LocalDate due = list.deletionDate().minusDays(step.daysBefore);
		if (today.isBefore(due)) {
			result.deletionDate = list.deletionDate();
			result.nextStep = step + " on " + due;
			return result.toResult();
		}
		boolean saved = doStep(list, step, today, params, ctx, result);
		if (saved && step == Step.COLLECT) {
			doStep(noticeRepository.findOpenList().orElseThrow(), Step.MAIL_1, today, params, ctx, result);
		}
		return result.toResult();
	}

	private static boolean isPartial(Params params) {
		return params.userId() != null
				|| (params.usersFrom() != null && params.usersFrom() > 0)
				|| (params.usersPercent() != null && params.usersPercent() < 100);
	}

	private boolean doStep(UserList list, Step step, LocalDate today, Params params, OperationContext ctx,
	                       Result result) {
		boolean test = isTest(params);
		LocalDate deletionDate = list.deletionDate();
		if (step.isMail() && today.isAfter(deletionDate.minusDays(step.daysBefore))) {
			deletionDate = today.plusDays(step.daysBefore);
			if (!test) {
				noticeRepository.setDeletionDate(list.id(), deletionDate);
			}
		}
		result.steps.add(step.name());
		result.deletionDate = deletionDate;
		int threads = clampThreads(params.threads());
		if (step == Step.COLLECT) {
			for (Notice notice : noticeRepository.findAll()) {
				if (usersRepository.findById(notice.userid()) == null) {
					drop(notice, test, result);
				}
			}
			List<Integer> userIds = sampleUsers(params, ctx);
			int total = userIds.size();
			AtomicInteger done = new AtomicInteger();
			forEach(threads, userIds, ctx, userId -> {
				collectUser(userId, list.id(), test, result);
				ctx.setProgress(done.incrementAndGet(), total);
			});
		} else {
			List<Notice> listed = noticeRepository.findListed(list.id());
			int total = listed.size();
			AtomicInteger done = new AtomicInteger();
			forEach(threads, listed, ctx, notice -> {
				checkListedUser(notice, step, test, result);
				ctx.setProgress(done.incrementAndGet(), total);
			});
		}
		if (test || ctx.isCancelled()) {
			return false;
		}
		noticeRepository.setNextStep(list.id(), step.next());
		return true;
	}

	private List<Integer> sampleUsers(Params params, OperationContext ctx) {
		if (params.userId() != null) {
			return List.of(params.userId());
		}
		int total = users.total();
		int from = params.usersFrom() == null ? 0 : Math.max(0, params.usersFrom());
		return users.sample(total, UserBatchReader.limit(total, params.usersPercent()), from, ctx);
	}

	private void collectUser(int userId, Integer listId, boolean test, Result result) {
		result.users.incrementAndGet();
		Notice notice;
		synchronized (dbLock) {
			notice = noticeRepository.find(userId).orElse(null);
		}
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
		if (notice != null && isBouncedRecently(notice)) {
			result.skippedBounced.add(notice.category(), userId);
			return;
		}
		String category = inactive.hadPro() ? InactiveUserNoticeRepository.CATEGORY_HAD_PRO
				: InactiveUserNoticeRepository.CATEGORY_NEVER_PRO;
		result.listed.add(category, userId);
		if (!test) {
			synchronized (dbLock) {
				noticeRepository.addToList(userId, inactive.user().email, category, listId);
			}
		}
	}

	private void checkListedUser(Notice notice, Step step, boolean test, Result result) {
		result.checked.incrementAndGet();
		if (findInactive(notice.userid()) == null) {
			drop(notice, test, result);
			return;
		}
		(step == Step.DELETE ? result.toDelete : result.toMail).add(notice.category(), notice.userid());
	}

	private void drop(Notice notice, boolean test, Result result) {
		result.dropped.add(notice.category(), notice.userid());
		if (!test) {
			synchronized (dbLock) {
				noticeRepository.delete(notice.userid());
			}
		}
	}

	private static boolean isBouncedRecently(Notice notice) {
		return InactiveUserNoticeRepository.STATUS_BOUNCED.equals(notice.status()) && notice.bouncedTime() != null
				&& LocalDateTime.now(ZoneOffset.UTC).isBefore(notice.bouncedTime().plusMonths(BOUNCED_RETRY_MONTHS));
	}

	private InactiveUser findInactive(int userId) {
		CloudUser user = usersRepository.findById(userId);
		if (user == null) {
			return null;
		}
		long proExpiry = userSubService.latestProExpiry(userId);
		return isFreeAndInactive(userId, user, proExpiry) ? new InactiveUser(user, proExpiry > 0) : null;
	}

	private boolean isFreeAndInactive(int userId, CloudUser user, long proExpiry) {
		long now = System.currentTimeMillis();
		UserFilesResults res = userdataService.generateFiles(userId, null, true, false, null);
		return freeOver2Years(user, now, proExpiry)
				&& now - lastDeviceSync(userId) > TWO_YEARS_MS
				&& now - lastFileActivity(res) > YEAR_MS;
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

	private long lastDeviceSync(int userId) {
		long last = 0;
		for (CloudUserDevice d : devicesRepository.findByUserid(userId)) {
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

		void putTo(Map<String, Object> r, String name) {
			r.put(name + "Count", hadPro.size() + neverPro.size());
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
		final List<String> steps = Collections.synchronizedList(new ArrayList<>());
		final UserLists listed = new UserLists();
		final UserLists dropped = new UserLists();
		final UserLists skippedDeleted = new UserLists();
		final UserLists skippedBounced = new UserLists();
		final UserLists toMail = new UserLists();
		final UserLists toDelete = new UserLists();
		final AtomicInteger users = new AtomicInteger();
		final AtomicInteger checked = new AtomicInteger();
		LocalDate deletionDate;
		String nextStep;

		Result(boolean testRun) {
			this.testRun = testRun;
		}

		Map<String, Object> toResult() {
			Map<String, Object> r = new LinkedHashMap<>();
			r.put("testRun", testRun);
			r.put("steps", String.join(", ", new ArrayList<>(steps)));
			r.put("deletionDate", String.valueOf(deletionDate));
			if (nextStep != null) {
				r.put("nextStep", nextStep);
			}
			r.put("users", users.get());
			r.put("checked", checked.get());
			listed.putTo(r, "listed");
			dropped.putTo(r, "dropped");
			skippedDeleted.putTo(r, "skippedDeleted");
			skippedBounced.putTo(r, "skippedBounced");
			toMail.putTo(r, "toMail");
			toDelete.putTo(r, "toDelete");
			return r;
		}
	}
}
