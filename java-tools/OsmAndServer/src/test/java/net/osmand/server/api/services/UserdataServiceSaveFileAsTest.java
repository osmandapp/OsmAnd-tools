package net.osmand.server.api.services;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.util.Date;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import com.google.gson.JsonObject;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;

public class UserdataServiceSaveFileAsTest {

	private static final long SOURCE_TIME = 1_700_000_000_000L;

	private final CloudUserFilesRepository filesRepository = mock(CloudUserFilesRepository.class);
	private final StorageService storageService = mock(StorageService.class);
	private final UserdataService service = new UserdataService();
	private final CloudUserDevice dev = new CloudUserDevice();

	@Before
	public void setUp() {
		service.filesRepository = filesRepository;
		service.storageService = storageService;
		dev.id = 3;
		dev.userid = 1;
	}

	@Test
	public void renameKeepsAnalysisAsSeparateCopy() {
		UserFile file = sourceFile();

		service.saveFileAs(file, dev, "Other/track.gpx", false);

		UserFile copy = savedFile();
		assertEquals(file.details, copy.details);
		assertNotSame(file.details, copy.details);
		assertArrayEquals(file.shortlinktiles, copy.shortlinktiles);
		assertEquals("Other/track.gpx", copy.name);
		assertEquals("s3", copy.storage);
		assertEquals(file.filesize, copy.filesize);
		assertEquals(file.zipfilesize, copy.zipfilesize);
		assertEquals(dev.id, copy.deviceid);
		verify(storageService).copyFile("s3", "user-1", "GPX/Folder/" + SOURCE_TIME + "-track.gpx.gz",
				"GPX/Other/" + copy.updatetime.getTime() + "-track.gpx.gz");
	}

	@Test
	public void duplicateLeavesAnalysisToBeRecalculated() {
		UserFile file = sourceFile();

		service.saveFileAs(file, dev, "Folder/track - 1.gpx", true);

		UserFile copy = savedFile();
		assertNull(copy.details);
		assertArrayEquals(file.shortlinktiles, copy.shortlinktiles);
	}

	@Test
	public void copyCleanupIsRegisteredBeforeCopying() {
		service.saveFileAs(sourceFile(), dev, "Other/track.gpx", false);

		String copyKey = "GPX/Other/" + savedFile().updatetime.getTime() + "-track.gpx.gz";
		InOrder order = inOrder(storageService);
		order.verify(storageService).deleteFileOnRollback("s3", "user-1", copyKey);
		order.verify(storageService).copyFile("s3", "user-1", "GPX/Folder/" + SOURCE_TIME + "-track.gpx.gz", copyKey);
	}

	@Test
	public void uploadCleanupIsRegisteredBeforeSaving() throws Exception {
		when(storageService.getDefaultStorage()).thenReturn("s3");
		byte[] content = "{\"file\":\"x\"}".getBytes(StandardCharsets.UTF_8);

		try (StorageService.InternalZipFile zip = StorageService.InternalZipFile.buildFromBytes(content)) {
			service.uploadFile(zip, dev, "Folder/track.gpx.info", "GPX", 123L);
		}

		String key = "GPX/Folder/" + savedFile().updatetime.getTime() + "-track.gpx.info.gz";
		InOrder order = inOrder(storageService);
		order.verify(storageService).deleteFileOnRollback("s3", "user-1", key);
		order.verify(storageService).save(any(), any(), any());
	}

	private UserFile savedFile() {
		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());

		return saved.getValue();
	}

	private static UserFile sourceFile() {
		UserFile file = new UserFile();
		file.userid = 1;
		file.deviceid = 2;
		file.type = "GPX";
		file.name = "Folder/track.gpx";
		file.updatetime = new Date(SOURCE_TIME);
		file.filesize = 700L;
		file.zipfilesize = 300L;
		file.storage = "s3";
		file.details = new JsonObject();
		file.details.addProperty("share", true);
		file.shortlinktiles = new String[] {"abc"};

		return file;
	}
}
