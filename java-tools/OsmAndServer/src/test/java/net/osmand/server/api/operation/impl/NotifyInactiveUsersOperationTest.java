package net.osmand.server.api.operation.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.Pageable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.test.util.ReflectionTestUtils;

import net.osmand.server.api.operation.InactiveUserCleanupRepository;
import net.osmand.server.api.operation.InactiveUserCleanupRepository.CleanupUser;
import net.osmand.server.api.operation.InactiveUserCleanupRepository.Cycle;
import net.osmand.server.api.operation.OperationContext;
import net.osmand.server.api.operation.OperationRepositoryConfiguration;
import net.osmand.server.api.operation.impl.NotifyInactiveUsersOperation.Params;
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
import net.osmand.server.api.services.UserSubscriptionService;
import net.osmand.server.api.services.UserdataService;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;

public class NotifyInactiveUsersOperationTest {

	private static final int USER_ID = 7;
	private static final long FILE_ID = 70;
	private static final String EMAIL = "user@example.com";
	private static final String FILE_NAME = "favorites.gpx";
	private static final String FILE_TYPE = "FAVOURITES";

	private static final Params REAL_RUN = new Params(false, false, null);
	private static final Params TEST_RUN = new Params(true, false, null);

	private final LocalDate today = LocalDate.now(ZoneOffset.UTC);
	private LocalDate runDay;

	private SingleConnectionDataSource dataSource;
	private JdbcTemplate jdbc;
	private InactiveUserCleanupRepository cleanupRepository;
	private UserdataService userdataService;
	private EmailSenderService emailSender;
	private ShareFileService shareFileService;
	private EmailRegistryService emailRegistry;
	private CloudUser user;
	private UserFile file;
	private NotifyInactiveUsersOperation operation;

	@Before
	public void setUp() throws Exception {
		dataSource = new SingleConnectionDataSource("jdbc:sqlite::memory:", true);
		jdbc = new JdbcTemplate(dataSource);
		OperationRepositoryConfiguration config = new OperationRepositoryConfiguration();
		ReflectionTestUtils.setField(config, "operationDataSourceInitialized", true);
		config.operationSchemaInitializer(jdbc).run(null);
		cleanupRepository = new InactiveUserCleanupRepository(jdbc);

		user = new CloudUser();
		user.id = USER_ID;
		user.email = EMAIL;
		user.regTime = yearsAgo(3);
		CloudUsersRepository usersRepository = mock(CloudUsersRepository.class);
		when(usersRepository.count()).thenReturn(1L);
		when(usersRepository.findAll(any(Pageable.class))).thenReturn(new PageImpl<>(List.of(user)));
		when(usersRepository.findById(USER_ID)).thenReturn(user);

		CloudUserDevice device = new CloudUserDevice();
		device.lang = "en";
		device.udpatetime = yearsAgo(3);
		CloudUserDevicesRepository devicesRepository = mock(CloudUserDevicesRepository.class);
		when(devicesRepository.findByUserid(USER_ID)).thenReturn(List.of(device));

		UserSubscriptionService userSubService = mock(UserSubscriptionService.class);

		file = new UserFile();
		file.id = FILE_ID;
		file.name = FILE_NAME;
		file.type = FILE_TYPE;
		CloudUserFilesRepository filesRepository = mock(CloudUserFilesRepository.class);
		when(filesRepository.findById(FILE_ID)).thenReturn(Optional.of(file));
		userdataService = mock(UserdataService.class);
		setFiles(List.of(new UserFileNoData(FILE_ID, USER_ID, 1, FILE_TYPE, FILE_NAME, yearsAgo(2), yearsAgo(2),
				100L, 50L, null, null)));

		emailSender = mock(EmailSenderService.class);
		when(emailSender.sendCloudInactiveEmail(anyString(), any(), anyString(), any(LocalDate.class)))
				.thenReturn(true);
		shareFileService = mock(ShareFileService.class);
		emailRegistry = mock(EmailRegistryService.class);

		operation = new NotifyInactiveUsersOperation(usersRepository, filesRepository, userdataService,
				devicesRepository, userSubService, cleanupRepository, emailSender, shareFileService, emailRegistry);
	}

	@After
	public void tearDown() {
		dataSource.destroy();
	}

	@Test
	public void firstRunCollectsUsersAndSendsEmailOne() {
		Map<String, Object> result = run(REAL_RUN);

		LocalDate deletionDate = runDay.plusDays(60);
		assertEquals("COLLECT, MAIL_1", result.get("steps"));
		assertEquals(deletionDate, openCycle().deletionDate());
		assertEquals("MAIL_2", openCycle().nextStep());
		CleanupUser cleanupUser = cleanupUser();
		assertEquals(InactiveUserCleanupRepository.STATUS_NOTIFIED, cleanupUser.status());
		assertEquals(1, cleanupUser.lastMail());
		verify(emailSender).sendCloudInactiveEmail(EMAIL, "en", InactiveUserCleanupRepository.CATEGORY_NEVER_PRO,
				deletionDate);
	}

	@Test
	public void runBeforeTheNextStepDoesNothing() {
		run(REAL_RUN);
		LocalDate collectionDay = runDay;
		Map<String, Object> result = run(REAL_RUN);

		assertEquals("MAIL_2 on " + collectionDay.plusDays(30), result.get("nextStep"));
		verify(emailSender, times(1)).sendCloudInactiveEmail(anyString(), any(), anyString(), any(LocalDate.class));
	}

	@Test
	public void lateEmailStepMovesTheDeletionDate() {
		Cycle cycle = cycle(today.plusDays(27), "MAIL_2", 1);

		Map<String, Object> result = run(REAL_RUN);

		LocalDate movedDate = runDay.plusDays(30);
		assertEquals(movedDate.toString(), result.get("deletionDate"));
		assertEquals(movedDate, openCycle().deletionDate());
		assertEquals(cycle.id(), openCycle().id());
		verify(emailSender).sendCloudInactiveEmail(EMAIL, "en", InactiveUserCleanupRepository.CATEGORY_NEVER_PRO,
				movedDate);
	}

	@Test
	public void repeatedEmailStepDoesNotSendTheSameEmailAgain() {
		cycle(today.plusDays(30), "MAIL_2", 2);

		Map<String, Object> result = run(REAL_RUN);

		assertEquals(1, result.get("mailedBeforeCount"));
		assertEquals("MAIL_3", openCycle().nextStep());
		verify(emailSender, never()).sendCloudInactiveEmail(anyString(), any(), anyString(), any(LocalDate.class));
	}

	@Test
	public void deletionDayDeletesFilesWhenAllEmailsWereAccepted() {
		cycle(today, "DELETE", 3);

		run(REAL_RUN);

		assertEquals(InactiveUserCleanupRepository.STATUS_DELETED, cleanupUser().status());
		assertTrue(cleanupRepository.findOpenCycle().isEmpty());
		verify(shareFileService).deleteAllShareFiles(USER_ID);
		verify(userdataService).deleteFileVersion(null, USER_ID, FILE_NAME, FILE_TYPE, file);
	}

	@Test
	public void deletionDayKeepsFilesWhenTheAddressIsBlocked() {
		cycle(today, "DELETE", 3);
		when(emailRegistry.getBlockedEmails()).thenReturn(Set.of(EMAIL));

		run(REAL_RUN);

		assertEquals(InactiveUserCleanupRepository.STATUS_UNDELIVERED, cleanupUser().status());
		assertNoFilesDeleted();
	}

	@Test
	public void deletionDayKeepsFilesWhenAnEmailWasNotAccepted() {
		cycle(today, "DELETE", 2);

		run(REAL_RUN);

		assertEquals(InactiveUserCleanupRepository.STATUS_UNDELIVERED, cleanupUser().status());
		assertNoFilesDeleted();
	}

	@Test
	public void changedEmailStopsFurtherNotices() {
		cycle(today.plusDays(30), "MAIL_2", 1);
		user.email = "new@example.com";

		Map<String, Object> result = run(REAL_RUN);

		assertEquals(1, result.get("droppedCount"));
		assertTrue(cleanupRepository.findAll().isEmpty());
		verify(emailSender, never()).sendCloudInactiveEmail(anyString(), any(), anyString(), any(LocalDate.class));
	}

	@Test
	public void changedEmailPreventsDeletion() {
		cycle(today, "DELETE", 3);
		when(emailRegistry.getBlockedEmails()).thenReturn(Set.of(EMAIL));
		user.email = "new@example.com";

		run(REAL_RUN);

		assertTrue(cleanupRepository.findAll().isEmpty());
		assertNoFilesDeleted();
	}

	@Test
	public void testRunOnTheDeletionDayChangesNothing() {
		cycle(today, "DELETE", 3);

		Map<String, Object> result = run(TEST_RUN);

		assertEquals(1, result.get("toDeleteCount"));
		assertEquals(InactiveUserCleanupRepository.STATUS_NOTIFIED, cleanupUser().status());
		assertEquals("DELETE", openCycle().nextStep());
		assertNoFilesDeleted();
	}

	@Test
	public void collectionSkipsUsersWhoseFilesWereDeleted() {
		cycle(today.minusDays(1), InactiveUserCleanupRepository.CYCLE_DONE, 3);
		cleanupRepository.markDeleted(USER_ID);

		Map<String, Object> result = run(REAL_RUN);

		assertEquals(1, result.get("skippedDeletedCount"));
		assertEquals(InactiveUserCleanupRepository.STATUS_DELETED, cleanupUser().status());
	}

	@Test
	public void collectionSkipsRecentlyUndeliveredUsers() {
		cycle(today.minusDays(1), InactiveUserCleanupRepository.CYCLE_DONE, 2);
		cleanupRepository.markUndelivered(USER_ID);

		Map<String, Object> result = run(REAL_RUN);

		assertEquals(1, result.get("skippedUndeliveredCount"));
		assertEquals(InactiveUserCleanupRepository.STATUS_UNDELIVERED, cleanupUser().status());
	}

	@Test
	public void collectionTakesUndeliveredUsersAgainAfterSixMonths() {
		cycle(today.minusDays(1), InactiveUserCleanupRepository.CYCLE_DONE, 2);
		cleanupRepository.markUndelivered(USER_ID);
		jdbc.update("UPDATE inactive_cleanup_user SET undelivered_time = datetime('now', '-7 months')");

		Map<String, Object> result = run(REAL_RUN);

		assertEquals(1, result.get("listedCount"));
		CleanupUser cleanupUser = cleanupUser();
		assertEquals(InactiveUserCleanupRepository.STATUS_NOTIFIED, cleanupUser.status());
		assertEquals(1, cleanupUser.mailsSent());
		assertNull(cleanupUser.undeliveredTime());
	}

	@Test
	public void collectionSkipsUsersWithoutFiles() {
		setFiles(List.of());

		Map<String, Object> result = run(REAL_RUN);

		assertEquals(1, result.get("skippedNoFilesCount"));
		assertTrue(cleanupRepository.findAll().isEmpty());
	}

	@SuppressWarnings("unchecked")
	private Map<String, Object> run(Params params) {
		runDay = LocalDate.now(ZoneOffset.UTC);
		return (Map<String, Object>) operation.run(params, new OperationContext());
	}

	private Cycle cycle(LocalDate deletionDate, String nextStep, int mailsSent) {
		Cycle cycle = cleanupRepository.createCycle(deletionDate, nextStep);
		cleanupRepository.addToList(USER_ID, EMAIL, InactiveUserCleanupRepository.CATEGORY_NEVER_PRO, cycle.id());
		for (int mail = 1; mail <= mailsSent; mail++) {
			cleanupRepository.markMailSent(USER_ID, mail);
		}
		return cycle;
	}

	private Cycle openCycle() {
		return cleanupRepository.findOpenCycle().orElseThrow();
	}

	private CleanupUser cleanupUser() {
		return cleanupRepository.findAll().get(0);
	}

	private void setFiles(List<UserFileNoData> files) {
		UserFilesResults res = new UserFilesResults();
		res.allFiles = files;
		when(userdataService.generateFiles(USER_ID, null, true, false, null)).thenReturn(res);
	}

	private void assertNoFilesDeleted() {
		verify(shareFileService, never()).deleteAllShareFiles(anyInt());
		verify(userdataService, never()).deleteFileVersion(any(), anyInt(), anyString(), anyString(), any());
	}

	private static Date yearsAgo(int years) {
		return new Date(System.currentTimeMillis() - TimeUnit.DAYS.toMillis(365L * years));
	}
}
