package net.osmand.server.api.services;

import static net.osmand.server.api.services.UserFileTestData.file;
import static net.osmand.server.api.services.UserFileTestData.gzip;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.zip.GZIPInputStream;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import com.amazonaws.services.s3.model.AmazonS3Exception;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.controllers.pub.UserSessionResources;

public class RenameFileServiceTest {

	private static final String GPX = "GPX";

	private final CloudUserFilesRepository filesRepository = mock(CloudUserFilesRepository.class);
	private final UserdataService userdataService = mock(UserdataService.class);
	private final RenameFileService service = new RenameFileService();
	private final CloudUserDevice dev = new CloudUserDevice();

	@Before
	public void setUp() throws IOException {
		service.userFilesRepository = filesRepository;
		service.userdataService = userdataService;
		service.sessionResources = mock(UserSessionResources.class);
		service.shareFileService = mock(ShareFileService.class);
		dev.id = 3;
		dev.userid = 1;
		when(userdataService.ok()).thenReturn(ResponseEntity.ok("{\"status\":\"ok\"}"));
		when(userdataService.saveFileAs(any(), any(), anyString(), anyBoolean())).thenReturn(ResponseEntity.ok("{}"));
		when(userdataService.uploadFile(any(), any(), anyString(), anyString(), anyLong())).thenReturn(ResponseEntity.ok("{}"));
	}

	@Test
	public void foreignTrackIsCopiedAsIsAndItsInfoGetsNewPath() throws IOException {
		UserFile track = track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "Morning Hike")));
		UserFile info = info("Folder/hike.gpx.info", gzip("{\"file\":\"\\/tracks\\/Folder\\/hike.gpx\",\"color\":\"#ff0000\"}"));
		when(userdataService.getLastFileVersion(dev.userid, "Folder/hike.gpx.info", GPX)).thenReturn(info);

		ResponseEntity<String> response = service.renameFile("Folder/hike.gpx", "Other/renamed.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).validateUserForUpload(dev, GPX, 50L);
		verify(userdataService).saveFileAs(track, dev, "Other/renamed.gpx", false);
		verify(userdataService).deleteRenamedFile(eq("Folder/hike.gpx"), eq("Other/renamed.gpx"), eq(GPX), eq(dev), any());
		ArgumentCaptor<StorageService.InternalZipFile> zip = ArgumentCaptor.forClass(StorageService.InternalZipFile.class);
		verify(userdataService).uploadFile(zip.capture(), eq(dev), eq("Other/renamed.gpx.info"), eq(GPX), anyLong());
		String renamedInfo = unzip(zip.getValue());
		assertTrue(renamedInfo, renamedInfo.contains("\"file\":\"\\/tracks\\/Other\\/renamed.gpx\""));
		assertTrue(renamedInfo, renamedInfo.contains("\"color\":\"#ff0000\""));
		verify(userdataService).deleteRenamedFile(eq("Folder/hike.gpx.info"), eq("Other/renamed.gpx.info"), eq(GPX), eq(dev), any());
	}

	@Test
	public void takenNameIsRefused() throws IOException {
		track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "hike")));
		track("Folder/taken.gpx", gzip(gpx("Garmin Connect", "taken")));

		ResponseEntity<String> response = service.renameFile("Folder/hike.gpx", "Folder/taken.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verifyNothingWritten();
	}

	@Test
	public void duplicateKeepsOriginalAndItsInfo() throws IOException {
		UserFile track = track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "hike")));
		UserFile info = info("Folder/hike.gpx.info", gzip("[]"));
		when(userdataService.getLastFileVersion(dev.userid, "Folder/hike.gpx.info", GPX)).thenReturn(info);

		service.renameFile("Folder/hike.gpx", "Folder/hike - 1.gpx", GPX, dev, true, null);

		verify(userdataService).saveFileAs(track, dev, "Folder/hike - 1.gpx", true);
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any(), any());
		verify(userdataService, never()).deleteFile(anyString(), anyString(), any(), any(), any());
	}

	@Test
	public void movesFolderTracksWithTheirInfoAndDropsInfoMissingInStorage() throws IOException {
		UserFile plain = file("Folder/plain.gpx");
		UserFile withInfo = file("Folder/with-info.gpx");
		UserFile lostInfoTrack = file("Folder/lost-info.gpx");
		UserFile lostInfo = file("Folder/lost-info.gpx.info");
		lostInfo.storage = "s3";
		AmazonS3Exception missing = new AmazonS3Exception("The specified key does not exist.");
		missing.setErrorCode("NoSuchKey");
		when(userdataService.getInputStream(lostInfo)).thenThrow(missing);
		folderFiles(plain, withInfo, info("Folder/with-info.gpx.info", gzip("{\"file\":\"\\/tracks\\/Folder\\/with-info.gpx\"}")),
				lostInfoTrack, lostInfo);

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(plain, dev, "Renamed/plain.gpx", false);
		verify(userdataService).saveFileAs(withInfo, dev, "Renamed/with-info.gpx", false);
		verify(userdataService).saveFileAs(lostInfoTrack, dev, "Renamed/lost-info.gpx", false);
		verify(userdataService).uploadFile(any(), eq(dev), eq("Renamed/with-info.gpx.info"), eq(GPX), anyLong());
		verify(userdataService).deleteRenamedFile(eq("Folder/plain.gpx"), eq("Renamed/plain.gpx"), eq(GPX), eq(dev), any());
		verify(userdataService).deleteRenamedFile(eq("Folder/with-info.gpx"), eq("Renamed/with-info.gpx"), eq(GPX), eq(dev), any());
		verify(userdataService).deleteRenamedFile(eq("Folder/with-info.gpx.info"), eq("Renamed/with-info.gpx.info"), eq(GPX), eq(dev), any());
		verify(userdataService).deleteRenamedFile(eq("Folder/lost-info.gpx"), eq("Renamed/lost-info.gpx"), eq(GPX), eq(dev), any());
		verify(userdataService).deleteFile("Folder/lost-info.gpx.info", GPX, null, null, dev);
		verify(userdataService, never()).getLastFileVersion(any(Integer.class), anyString(), anyString());
	}

	@Test
	public void existingFolderIsRefused() throws IOException {
		folderFiles(file("Folder/a.gpx"));
		when(filesRepository.findLatestFilesByFolderName(dev.userid, "Renamed/", GPX)).thenReturn(List.of(file("Renamed/b.gpx")));

		ResponseEntity<String> response = service.renameFolder("Folder", "Renamed", GPX, dev, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verifyNothingWritten();
	}

	private UserFile track(String name, byte[] data) {
		UserFile track = file(name);
		track.data = data;
		when(userdataService.getLastFileVersion(dev.userid, name, GPX)).thenReturn(track);

		return track;
	}

	private void folderFiles(UserFile... files) {
		when(filesRepository.findLatestFilesByFolderName(dev.userid, "Folder/", GPX)).thenReturn(List.of(files));
	}

	private void verifyNothingWritten() throws IOException {
		verify(userdataService, never()).saveFileAs(any(), any(), anyString(), anyBoolean());
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any(), any());
		verify(userdataService, never()).deleteFile(anyString(), anyString(), any(), any(), any());
	}

	private static UserFile info(String name, byte[] data) {
		UserFile info = file(name);
		info.data = data;

		return info;
	}

	private static String gpx(String creator, String name) {
		return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<gpx version=\"1.1\" creator=\"" + creator
				+ "\" xmlns=\"http://www.topografix.com/GPX/1/1\"><metadata><name>" + name + "</name></metadata>"
				+ "<trk><name>" + name + "</name><trkseg><trkpt lat=\"50.1\" lon=\"30.1\"/><trkpt lat=\"50.2\" lon=\"30.2\"/>"
				+ "</trkseg></trk></gpx>\n";
	}

	private static String unzip(StorageService.InternalZipFile zip) throws IOException {
		try (InputStream in = new GZIPInputStream(zip.getInputStream())) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}
}
