package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import com.google.gson.JsonObject;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.api.repo.ShareFileRepository;
import net.osmand.server.api.repo.ShareFileRepository.ShareFile;
import net.osmand.server.api.repo.ShareFileRepository.ShareFilesAccess;

public class ShareFileServiceAccessTest {

	private static final int OWNER_ID = 1;
	private static final int USER_ID = 2;
	private static final String NAME = "track.gpx";
	private static final String TYPE = "GPX";

	private final ShareFileService service = new ShareFileService();
	private final UserFile original = new UserFile();
	private final CloudUserDevice dev = new CloudUserDevice();

	@Before
	public void setUp() {
		service.shareFileRepository = mock(ShareFileRepository.class);
		service.filesRepository = mock(CloudUserFilesRepository.class);
		service.userdataService = mock(UserdataService.class);
		service.emailSender = mock(EmailSenderService.class);
		dev.userid = USER_ID;
		original.userid = OWNER_ID;
		original.name = NAME;
		original.type = TYPE;
		original.filesize = 1L;
		original.zipfilesize = 1L;
		original.updatetime = new Date();
		original.clienttime = new Date();
		original.details = new JsonObject();
		when(service.filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(OWNER_ID, NAME, TYPE))
				.thenReturn(original);
	}

	@Test
	public void pendingAndBlockedUsersCannotReadPrivateFile() throws Exception {
		for (String status : List.of("PENDING", "BLOCKED")) {
			giveAccess(status, false);
			assertFalse(status, isReadable());
		}
	}

	@Test
	public void approvedUserCanReadPrivateFile() throws Exception {
		giveAccess("READ", false);
		assertTrue(isReadable());
	}

	@Test
	public void publicFileIsReadableWithAnyStatus() throws Exception {
		for (String status : List.of("READ", "PENDING", "BLOCKED")) {
			giveAccess(status, true);
			assertTrue(status, isReadable());
		}
	}

	@Test
	public void ownerUpdatesRequestsOfTheFile() {
		ShareFile file = shareFile(10, false);
		ShareFilesAccess first = request(100, file);
		ShareFilesAccess second = request(101, file);

		assertTrue(service.updateRequests(file, Map.of(100, "approved", 101, "blocked")));
		assertEquals("READ", first.access);
		assertEquals("BLOCKED", second.access);
	}

	@Test
	public void requestOfAnotherFileRejectsTheWholeUpdate() {
		ShareFile file = shareFile(10, false);
		ShareFilesAccess own = request(100, file);
		ShareFilesAccess foreign = request(200, shareFile(20, false));
		Map<Integer, String> requests = new LinkedHashMap<>();
		requests.put(100, "approved");
		requests.put(200, "approved");

		assertFalse(service.updateRequests(file, requests));
		assertEquals("PENDING", own.access);
		assertEquals("PENDING", foreign.access);
		verify(service.shareFileRepository, never()).saveAndFlush(any(ShareFilesAccess.class));
		verifyNoInteractions(service.emailSender);
	}

	@SuppressWarnings("unchecked")
	private boolean isReadable() throws Exception {
		UserFile file = service.getSharedWithMeFile(NAME, TYPE, dev);
		boolean readable = file != null;
		if (readable) {
			assertSame(original, file);
		} else {
			assertNull(file);
		}
		assertEquals(readable ? List.of(original) : List.of(), service.getOriginalSharedWithMeFiles(dev, TYPE));

		service.userdataService = mock(UserdataService.class);
		service.getSharedWithMe(USER_ID, TYPE);
		ArgumentCaptor<List<UserFileNoData>> listed = ArgumentCaptor.forClass(List.class);
		verify(service.userdataService).getUserFilesResults(listed.capture(), anyInt(), anyBoolean());
		assertEquals(readable ? 1 : 0, listed.getValue().size());

		String saveError = service.saveSharedFile(NAME, TYPE, "copy.gpx", dev).getBody();
		assertEquals(readable ? "Zip file not found" : "Shared file not found", saveError);
		return readable;
	}

	private void giveAccess(String status, boolean publicAccess) {
		ShareFilesAccess access = new ShareFilesAccess();
		access.file = shareFile(10, publicAccess);
		access.access = status;
		when(service.shareFileRepository.findShareFilesAccessListByUserId(USER_ID)).thenReturn(List.of(access));
	}

	private ShareFilesAccess request(int id, ShareFile file) {
		ShareFilesAccess access = new ShareFilesAccess();
		access.id = id;
		access.file = file;
		access.access = "PENDING";
		when(service.shareFileRepository.findShareFilesAccessById(id)).thenReturn(access);
		return access;
	}

	private ShareFile shareFile(long id, boolean publicAccess) {
		ShareFile file = new ShareFile();
		file.id = id;
		file.ownerid = OWNER_ID;
		file.filepath = NAME;
		file.name = NAME;
		file.type = TYPE;
		file.shareKey = UUID.randomUUID();
		file.publicAccess = publicAccess;
		return file;
	}
}
