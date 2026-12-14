package net.osmand.server.api.services;

import static net.osmand.server.api.services.UserFileTestData.file;
import static net.osmand.server.api.services.UserFileTestData.gzip;
import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.junit.Before;
import org.junit.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import com.amazonaws.services.s3.model.AmazonS3Exception;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.controllers.pub.UserSessionResources;
import net.osmand.server.utils.exception.OsmAndPublicApiException;

public class RenameFileServiceFolderTest {

	private static final String GPX = "GPX";

	private final CloudUserFilesRepository filesRepository = mock(CloudUserFilesRepository.class);
	private final UserdataService userdataService = mock(UserdataService.class);
	private final ShareFileService shareFileService = mock(ShareFileService.class);
	private final RenameFileService service = new RenameFileService();
	private final CloudUserDevice dev = new CloudUserDevice();

	@Before
	public void setUp() {
		service.userFilesRepository = filesRepository;
		service.userdataService = userdataService;
		service.sessionResources = mock(UserSessionResources.class);
		service.shareFileService = shareFileService;
		dev.id = 3;
		dev.userid = 1;
		when(userdataService.ok()).thenReturn(ResponseEntity.ok("{\"status\":\"ok\"}"));
		when(userdataService.saveFileAs(any(), any(), anyString(), anyBoolean())).thenReturn(ResponseEntity.ok("{}"));
	}

	@Test
	public void storageReadErrorStopsBeforeAnyWrite() throws IOException {
		UserFile info = file("Folder/broken.gpx.info");
		info.storage = "s3";
		folderFiles(file("Folder/first.gpx"), file("Folder/broken.gpx"), info);
		when(userdataService.getInputStream(info)).thenThrow(new IllegalStateException("storage is down"));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verifyNothingWritten();
	}

	@Test
	public void infoMissingInStorageIsDroppedAndTracksAreRenamed() throws IOException {
		UserFile track = file("Folder/track.gpx");
		UserFile info = file("Folder/track.gpx.info");
		info.storage = "s3";
		folderFiles(track, info);
		AmazonS3Exception missing = new AmazonS3Exception("The specified key does not exist.");
		missing.setErrorCode("NoSuchKey");
		when(userdataService.getInputStream(info)).thenThrow(missing);

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).deleteFile("Folder/track.gpx.info", GPX, null, null, dev);
		verify(userdataService).deleteRenamedFile("Folder/track.gpx", "Renamed/track.gpx", GPX, dev);
	}

	@Test
	public void localInfoWithoutDataIsDroppedAndTracksAreRenamed() throws IOException {
		UserFile info = file("Folder/track.gpx.info");
		info.storage = "local";
		folderFiles(file("Folder/track.gpx"), info);

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).deleteFile("Folder/track.gpx.info", GPX, null, null, dev);
		verify(userdataService, never()).getInputStream(any(UserFile.class));
	}

	@Test
	public void shareOfAnotherTypeOnTargetPathStopsBeforeAnyWrite() throws IOException {
		folderFiles(file("Folder/a.gpx"), file("Folder/b.gpx"));
		when(shareFileService.isShareMoveBlocked("Folder/b.gpx", "Renamed/b.gpx", GPX, dev.userid)).thenReturn(true);

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verifyNothingWritten();
	}

	@Test
	public void brokenInfoIsDroppedAndTracksAreRenamed() throws IOException {
		UserFile broken = file("Folder/broken.gpx");
		folderFiles(file("Folder/first.gpx"), broken, info("Folder/broken.gpx.info", "not gzip".getBytes(StandardCharsets.UTF_8)));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(broken, dev, "Renamed/broken.gpx", false);
		verify(userdataService).deleteFile("Folder/broken.gpx.info", GPX, null, null, dev);
		verify(userdataService).deleteRenamedFile("Folder/broken.gpx", "Renamed/broken.gpx", GPX, dev);
		verify(userdataService).deleteRenamedFile("Folder/first.gpx", "Renamed/first.gpx", GPX, dev);
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
	}

	@Test
	public void infoThatIsNotJsonObjectIsDropped() throws IOException {
		folderFiles(file("Folder/track.gpx"), info("Folder/track.gpx.info", gzip("[]")));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).deleteFile("Folder/track.gpx.info", GPX, null, null, dev);
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
	}

	@Test
	public void movesTracksWithTheirInfo() throws IOException {
		UserFile plain = file("Folder/plain.gpx");
		UserFile withInfo = file("Folder/with-info.gpx");
		folderFiles(plain, withInfo, info("Folder/with-info.gpx.info", gzip("{\"file\":\"\\/tracks\\/Folder\\/with-info.gpx\"}")));
		when(userdataService.uploadFile(any(), any(), anyString(), anyString(), anyLong())).thenReturn(ResponseEntity.ok("{}"));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(plain, dev, "Renamed/plain.gpx", false);
		verify(userdataService).saveFileAs(withInfo, dev, "Renamed/with-info.gpx", false);
		verify(userdataService).uploadFile(any(), eq(dev), eq("Renamed/with-info.gpx.info"), eq(GPX), anyLong());
		verify(userdataService).deleteRenamedFile("Folder/plain.gpx", "Renamed/plain.gpx", GPX, dev);
		verify(userdataService).deleteRenamedFile("Folder/with-info.gpx", "Renamed/with-info.gpx", GPX, dev);
		verify(userdataService).deleteRenamedFile("Folder/with-info.gpx.info", "Renamed/with-info.gpx.info", GPX, dev);
		verify(userdataService, never()).getLastFileVersion(any(Integer.class), anyString(), anyString());
	}

	@Test
	public void checksQuotaOnceWithTheLargestFile() throws IOException {
		UserFile large = file("Folder/large.gpx");
		large.zipfilesize = 70L;
		folderFiles(file("Folder/a.gpx"), large, file("Folder/b.gpx"));

		service.renameFolder("Folder", "Renamed", GPX, dev, null);

		verify(userdataService, times(1)).validateUserForUpload(any(), anyString(), anyLong());
		verify(userdataService).validateUserForUpload(dev, GPX, 70L);
	}

	@Test
	public void nestedFoldersMoveWithTheirParent() throws IOException {
		UserFile top = file("Folder/top.gpx");
		UserFile nested = file("Folder/sub/nested.gpx");
		UserFile deep = file("Folder/sub/deeper/deep.gpx");
		folderFiles(top, nested, deep, info("Folder/sub/nested.gpx.info", gzip("{\"file\":\"\\/tracks\\/Folder\\/sub\\/nested.gpx\"}")));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(top, dev, "Renamed/top.gpx", false);
		verify(userdataService).saveFileAs(nested, dev, "Renamed/sub/nested.gpx", false);
		verify(userdataService).saveFileAs(deep, dev, "Renamed/sub/deeper/deep.gpx", false);
		verify(userdataService).deleteRenamedFile("Folder/sub/deeper/deep.gpx", "Renamed/sub/deeper/deep.gpx", GPX, dev);
		verify(userdataService).deleteRenamedFile("Folder/sub/nested.gpx.info", "Renamed/sub/nested.gpx.info", GPX, dev);
		verify(userdataService, never()).getInputStream(any(UserFile.class));
	}

	@Test
	public void emptyFolderSkipsQuotaCheck() throws IOException {
		UserFile deleted = file("Folder/deleted.gpx");
		deleted.filesize = -1L;
		folderFiles(deleted);

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService, never()).validateUserForUpload(any(), anyString(), anyLong());
	}

	@Test
	public void quotaRefusalStopsBeforeReadingInfo() throws IOException {
		UserFile info = file("Folder/a.gpx.info");
		info.storage = "s3";
		folderFiles(file("Folder/a.gpx"), info);
		doThrow(new OsmAndPublicApiException(UserdataService.ERROR_CODE_PRO_USERS, "full"))
				.when(userdataService).validateUserForUpload(any(), anyString(), anyLong());

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verify(userdataService, never()).getInputStream(any(UserFile.class));
		verifyNothingWritten();
	}

	@Test
	public void existingFolderIsRefused() throws IOException {
		folderFiles(file("Folder/a.gpx"));
		when(filesRepository.findLatestFilesByFolderName(dev.userid, "Renamed/", GPX)).thenReturn(List.of(file("Renamed/b.gpx")));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verifyNothingWritten();
	}

	@Test
	public void folderWithOnlyDeletedFilesIsFree() throws IOException {
		folderFiles(file("Folder/a.gpx"));
		UserFile deleted = file("Renamed/b.gpx");
		deleted.filesize = -1L;
		when(filesRepository.findLatestFilesByFolderName(dev.userid, "Renamed/", GPX))
				.thenReturn(List.of(deleted, file("Renamed/orphan.gpx.info")));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).deleteRenamedFile("Folder/a.gpx", "Renamed/a.gpx", GPX, dev);
	}

	private void verifyNothingWritten() throws IOException {
		verify(userdataService, never()).saveFileAs(any(), any(), anyString(), anyBoolean());
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any());
		verify(userdataService, never()).deleteFile(anyString(), anyString(), any(), any(), any());
	}

	private void folderFiles(UserFile... files) {
		when(filesRepository.findLatestFilesByFolderName(dev.userid, "Folder/", GPX)).thenReturn(List.of(files));
	}

	private static UserFile info(String name, byte[] data) {
		UserFile info = file(name);
		info.data = data;

		return info;
	}
}
