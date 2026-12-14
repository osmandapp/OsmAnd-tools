package net.osmand.server.api.services;

import static net.osmand.server.api.services.UserFileTestData.file;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.Before;
import org.junit.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;

public class WebUserdataServiceRefreshListFilesTest {

	private static final String INFO = "Folder/track.gpx.info";

	private final CloudUserFilesRepository filesRepository = mock(CloudUserFilesRepository.class);
	private final UserdataService userdataService = mock(UserdataService.class);
	private final WebUserdataService service = new WebUserdataService();
	private final CloudUserDevice dev = new CloudUserDevice();
	private final UserFile info = file(INFO);

	@Before
	public void setUp() {
		ShareFileService shareFileService = mock(ShareFileService.class);
		when(shareFileService.getFilesByOwner(anyInt())).thenReturn(Map.of());
		service.shareFileService = shareFileService;
		service.userdataService = userdataService;
		service.userFilesRepository = filesRepository;
		dev.userid = 1;
		info.id = 5;
		info.storage = "local";

		UserFilesResults files = new UserFilesResults();
		files.uniqueFiles = List.of(new UserFileNoData(info));
		when(userdataService.generateFiles(1, INFO, false, true, Set.of("GPX"))).thenReturn(files);
		when(filesRepository.findById(5L)).thenReturn(Optional.of(info));
	}

	@Test
	public void fileWithoutStoredContentIsMarkedAsError() {
		ResponseEntity<String> response = service.refreshListFiles(
				List.of(new WebUserdataService.UserFileUpdate(INFO, "GPX", false, null)), dev);

		assertEquals(HttpStatus.OK, response.getStatusCode());
		assertTrue(info.details.get(WebUserdataService.ERROR_DETAILS).getAsString().contains("no-input-stream"));
		verify(filesRepository).save(info);
	}

	@Test
	public void localFileWithoutDataHasNoStream() {
		UserdataService realService = new UserdataService();

		assertNull(realService.getInputStream(info));
	}
}
