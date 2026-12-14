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
import java.util.zip.GZIPInputStream;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.controllers.pub.UserSessionResources;

public class RenameFileServiceFileTest {

	private static final String GPX = "GPX";

	private final UserdataService userdataService = mock(UserdataService.class);
	private final ShareFileService shareFileService = mock(ShareFileService.class);
	private final RenameFileService service = new RenameFileService();
	private final CloudUserDevice dev = new CloudUserDevice();

	@Before
	public void setUp() throws IOException {
		service.userdataService = userdataService;
		service.sessionResources = mock(UserSessionResources.class);
		service.shareFileService = shareFileService;
		dev.id = 3;
		dev.userid = 1;
		when(userdataService.saveFileAs(any(), any(), anyString(), anyBoolean())).thenReturn(ResponseEntity.ok("{}"));
		when(userdataService.uploadFile(any(), any(), anyString(), anyString(), anyLong())).thenReturn(ResponseEntity.ok("{}"));
	}

	@Test
	public void foreignTrackIsCopiedAsIs() throws IOException {
		UserFile track = track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "Morning Hike")));

		ResponseEntity<String> response = service.renameFile("Folder/hike.gpx", "Folder/renamed.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).validateUserForUpload(dev, GPX, 50L);
		verify(userdataService).saveFileAs(track, dev, "Folder/renamed.gpx", false);
		verify(userdataService).deleteRenamedFile("Folder/hike.gpx", "Folder/renamed.gpx", GPX, dev);
	}

	@Test
	public void osmAndTrackIsUploadedWithNewName() throws IOException {
		track("Folder/walk.gpx", gzip(gpx("OsmAnd Maps 5.5", "walk")));
		StringBuilder uploaded = new StringBuilder();
		when(userdataService.uploadFile(any(), eq(dev), eq("Folder/renamed.gpx"), eq(GPX), anyLong())).thenAnswer(invocation -> {
			uploaded.append(unzip(invocation.getArgument(0)));
			return ResponseEntity.ok("{}");
		});

		service.renameFile("Folder/walk.gpx", "Folder/renamed.gpx", GPX, dev, false, null);

		assertTrue(uploaded.toString(), uploaded.toString().contains("<name>renamed</name>"));
		verify(userdataService, never()).saveFileAs(any(), any(), anyString(), anyBoolean());
	}

	@Test
	public void takenNameIsRefused() throws IOException {
		track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "hike")));
		track("Folder/taken.gpx", gzip(gpx("Garmin Connect", "taken")));

		ResponseEntity<String> response = service.renameFile("Folder/hike.gpx", "Folder/taken.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verify(userdataService, never()).saveFileAs(any(), any(), anyString(), anyBoolean());
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any());
	}

	@Test
	public void sharedTrackCannotTakePathOfAnotherShare() throws IOException {
		track("trip.gpx", gzip(gpx("Garmin Connect", "trip")));
		when(shareFileService.isShareMoveBlocked("trip.gpx", "favorites-Home.gpx", GPX, dev.userid)).thenReturn(true);

		ResponseEntity<String> response = service.renameFile("trip.gpx", "favorites-Home.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
		verify(userdataService, never()).saveFileAs(any(), any(), anyString(), anyBoolean());
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any());
	}

	@Test
	public void nameOfDeletedFileIsFree() throws IOException {
		UserFile track = track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "hike")));
		UserFile deleted = track("Folder/old.gpx", null);
		deleted.filesize = -1L;

		ResponseEntity<String> response = service.renameFile("Folder/hike.gpx", "Folder/old.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(track, dev, "Folder/old.gpx", false);
	}

	@Test
	public void brokenOsmAndTrackIsCopiedAsIs() throws IOException {
		String broken = gpx("OsmAnd Maps 5.5", "walk").replace("<trkpt lat=\"50.2\"", "<trkpt><ele>1</ele<</trkpt><trkpt lat=\"50.2\"");
		UserFile track = track("Folder/walk.gpx", gzip(broken));

		ResponseEntity<String> response = service.renameFile("Folder/walk.gpx", "Folder/renamed.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(track, dev, "Folder/renamed.gpx", false);
		verify(userdataService, never()).uploadFile(any(), any(), anyString(), anyString(), anyLong());
	}

	@Test
	public void trackThatIsNotGzipIsCopiedInsteadOfFailing() throws IOException {
		UserFile track = track("Folder/plain.gpx", gpx("Garmin Connect", "plain").getBytes(StandardCharsets.UTF_8));

		ResponseEntity<String> response = service.renameFile("Folder/plain.gpx", "Folder/renamed.gpx", GPX, dev, false, null);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		verify(userdataService).saveFileAs(track, dev, "Folder/renamed.gpx", false);
	}

	@Test
	public void infoGetsNewTrackPath() throws IOException {
		track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "hike")));
		UserFile info = file("Folder/hike.gpx.info");
		info.data = gzip("{\"file\":\"\\/tracks\\/Folder\\/hike.gpx\",\"color\":\"#ff0000\"}");
		when(userdataService.getLastFileVersion(dev.userid, "Folder/hike.gpx.info", GPX)).thenReturn(info);

		service.renameFile("Folder/hike.gpx", "Other/renamed.gpx", GPX, dev, false, null);

		ArgumentCaptor<StorageService.InternalZipFile> zip = ArgumentCaptor.forClass(StorageService.InternalZipFile.class);
		verify(userdataService).uploadFile(zip.capture(), eq(dev), eq("Other/renamed.gpx.info"), eq(GPX), anyLong());
		String renamedInfo = unzip(zip.getValue());
		assertTrue(renamedInfo, renamedInfo.contains("\"file\":\"\\/tracks\\/Other\\/renamed.gpx\""));
		assertTrue(renamedInfo, renamedInfo.contains("\"color\":\"#ff0000\""));
		verify(userdataService).deleteRenamedFile("Folder/hike.gpx.info", "Other/renamed.gpx.info", GPX, dev);
	}

	@Test
	public void duplicateKeepsOriginalAndItsInfo() throws IOException {
		UserFile track = track("Folder/hike.gpx", gzip(gpx("Garmin Connect", "hike")));
		UserFile info = file("Folder/hike.gpx.info");
		info.data = gzip("[]");
		when(userdataService.getLastFileVersion(dev.userid, "Folder/hike.gpx.info", GPX)).thenReturn(info);

		service.renameFile("Folder/hike.gpx", "Folder/hike - 1.gpx", GPX, dev, true, null);

		verify(userdataService).saveFileAs(track, dev, "Folder/hike - 1.gpx", true);
		verify(userdataService, never()).deleteRenamedFile(anyString(), anyString(), anyString(), any());
		verify(userdataService, never()).deleteFile(anyString(), anyString(), any(), any(), any());
	}

	private UserFile track(String name, byte[] data) {
		UserFile track = file(name);
		track.data = data;
		when(userdataService.getLastFileVersion(dev.userid, name, GPX)).thenReturn(track);

		return track;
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
