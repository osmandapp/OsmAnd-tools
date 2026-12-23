package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.controllers.user.MapApiController.FileData;

public class UserdataServiceDeleteVersionsTest {

	private static final int USER_ID = 7;

	private UserdataService service;
	private CloudUserFilesRepository filesRepository;
	private StorageService storageService;
	private CloudMapFilesService cloudMapFilesService;
	private CloudUserDevice dev;

	@Before
	public void setUp() {
		service = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		storageService = mock(StorageService.class);
		cloudMapFilesService = mock(CloudMapFilesService.class);
		ReflectionTestUtils.setField(service, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(service, "storageService", storageService);
		ReflectionTestUtils.setField(service, "cloudMapFilesService", cloudMapFilesService);
		ReflectionTestUtils.setField(service, "shareFileService", mock(ShareFileService.class));
		dev = new CloudUserDevice();
		dev.userid = USER_ID;
		dev.id = 1;
	}

	@Test
	public void deletesEachVersionAndReportsPerItem() {
		UserFile existing = version("a.gpx", 100, 10);
		UserFile broken = version("c.gpx", 300, 10);
		when(filesRepository.findTopByUseridAndNameAndTypeAndUpdatetime(USER_ID, "a.gpx", "GPX", new Date(100)))
				.thenReturn(existing);
		when(filesRepository.findTopByUseridAndNameAndTypeAndUpdatetime(USER_ID, "c.gpx", "GPX", new Date(300)))
				.thenReturn(broken);
		doThrow(new RuntimeException("s3")).when(storageService).deleteFile(any(), any(), eq("GPX/c.gpx"));
		when(cloudMapFilesService.isDeletedMapMarker("old.obf", "FILE", 0)).thenReturn(true);

		ResponseEntity<String> response = service.deleteFileVersions(List.of(
				file("a.gpx", "GPX", 100), file("b.gpx", "GPX", 200),
				file("c.gpx", "GPX", 300), file("old.obf", "FILE", 0)), dev);

		assertEquals(200, response.getStatusCode().value());
		JSONObject json = new JSONObject(response.getBody());
		assertEquals("ok", json.getString("status"));
		JSONArray results = json.getJSONArray("results");
		assertEquals("deleted", results.getJSONObject(0).getString("status"));
		assertEquals("already_missing", results.getJSONObject(1).getString("status"));
		assertEquals("failed", results.getJSONObject(2).getString("status"));
		assertEquals("already_missing", results.getJSONObject(3).getString("status"));
		assertEquals(300L, results.getJSONObject(2).getLong("updatetime"));
		verify(filesRepository).delete(existing);
		verify(filesRepository, never()).delete(broken);
		verify(filesRepository, never()).findTopByUseridAndNameAndTypeAndUpdatetime(
				eq(USER_ID), eq("old.obf"), anyString(), any());
	}

	@Test
	public void rejectsTooLargeOrInvalidBatch() {
		List<FileData> files = new ArrayList<>();
		for (int i = 0; i <= UserdataService.DELETE_FILE_VERSIONS_LIMIT; i++) {
			files.add(file("f" + i, "GPX", i + 1));
		}
		assertEquals(400, service.deleteFileVersions(files, dev).getStatusCode().value());
		assertEquals(400, service.deleteFileVersions(List.of(file("a.gpx", "GPX", null)), dev)
				.getStatusCode().value());
		verify(filesRepository, never()).delete(any(UserFile.class));
	}

	@Test
	public void deleteFileSkipsTombstoneOverDeletedFile() {
		UserFile tombstone = version("a.gpx", 100, -1);
		when(filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(USER_ID, "a.gpx", "GPX"))
				.thenReturn(tombstone);
		service.deleteFile("a.gpx", "GPX", null, null, dev);
		verify(filesRepository, never()).saveAndFlush(any(UserFile.class));

		when(filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(USER_ID, "a.gpx", "GPX"))
				.thenReturn(version("a.gpx", 100, 10));
		service.deleteFile("a.gpx", "GPX", null, null, dev);
		verify(filesRepository).saveAndFlush(any(UserFile.class));
	}

	private static FileData file(String name, String type, Integer updatetime) {
		FileData file = new FileData();
		file.name = name;
		file.type = type;
		file.updatetime = updatetime == null ? null : updatetime.longValue();
		return file;
	}

	private static UserFile version(String name, long updatetime, long zipfilesize) {
		UserFile file = new UserFile();
		file.userid = USER_ID;
		file.name = name;
		file.type = "GPX";
		file.updatetime = new Date(updatetime);
		file.zipfilesize = zipfilesize;
		file.storage = "s3";
		file.storagename = "GPX/" + name;
		return file;
	}
}
