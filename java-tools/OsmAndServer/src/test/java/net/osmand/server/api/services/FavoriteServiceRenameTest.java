package net.osmand.server.api.services;

import static net.osmand.server.api.services.FavoriteService.FILE_TYPE_FAVOURITES;
import static net.osmand.server.api.services.UserFileTestData.file;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import org.junit.Before;
import org.junit.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.services.StorageService.InternalZipFile;

public class FavoriteServiceRenameTest {

	private static final String OLD_NAME = "favorites-Old.gpx";
	private static final String NEW_NAME = "favorites-New.gpx";

	private final UserdataService userdataService = mock(UserdataService.class);
	private final ShareFileService shareFileService = mock(ShareFileService.class);
	private final FavoriteService service = new FavoriteService();
	private final CloudUserDevice dev = new CloudUserDevice();
	private InternalZipFile group;

	@Before
	public void setUp() throws IOException {
		service.userdataService = userdataService;
		service.shareFileService = shareFileService;
		dev.userid = 1;
		group = InternalZipFile.buildFromBytes("<gpx/>".getBytes(StandardCharsets.UTF_8));
	}

	@Test
	public void takenGroupNameIsRefused() throws IOException {
		when(userdataService.getLastFileVersion(dev.userid, NEW_NAME, FILE_TYPE_FAVOURITES)).thenReturn(file(NEW_NAME));

		ResponseEntity<String> response = service.renameFavFolder(OLD_NAME, NEW_NAME, group, dev);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any());
	}

	@Test
	public void sharedGroupCannotTakePathOfAnotherShare() throws IOException {
		when(shareFileService.isShareMoveBlocked(OLD_NAME, NEW_NAME, FILE_TYPE_FAVOURITES, dev.userid)).thenReturn(true);

		ResponseEntity<String> response = service.renameFavFolder(OLD_NAME, NEW_NAME, group, dev);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
	}

	@Test
	public void freeGroupNameIsRenamed() throws IOException {
		service.renameFavFolder(OLD_NAME, NEW_NAME, group, dev);

		verify(userdataService).uploadFile(eq(group), eq(dev), eq(NEW_NAME), eq(FILE_TYPE_FAVOURITES), anyLong());
		verify(userdataService).deleteRenamedFile(OLD_NAME, NEW_NAME, FILE_TYPE_FAVOURITES, dev);
	}

	@Test
	public void sameFileNameIsUpdatedInPlace() throws IOException {
		service.renameFavFolder(OLD_NAME, OLD_NAME, group, dev);

		verify(userdataService).uploadFile(any(), any(), anyString(), anyString(), anyLong());
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any());
		verify(userdataService, never()).getLastFileVersion(dev.userid, OLD_NAME, FILE_TYPE_FAVOURITES);
	}
}
