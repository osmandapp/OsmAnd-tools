package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.services.StorageService.InternalZipFile;

public class UserdataServiceNfcNameTest {

	private static final String NFC_NAME = "favorites-Köln-Test.gpx";
	private static final String NFD_NAME = "favorites-Köln-Test.gpx";
	private static final String TYPE = UserdataService.FILE_TYPE_FAVOURITES;

	private UserdataService service;
	private CloudUserFilesRepository filesRepository;
	private StorageService storageService;
	private ShareFileService shareFileService;

	@Before
	public void setUp() {
		service = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		storageService = mock(StorageService.class);
		shareFileService = mock(ShareFileService.class);
		ReflectionTestUtils.setField(service, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(service, "storageService", storageService);
		ReflectionTestUtils.setField(service, "shareFileService", shareFileService);
		NfcFileNameService nfcFileNameService = new NfcFileNameService();
		ReflectionTestUtils.setField(nfcFileNameService, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(nfcFileNameService, "transactionManager", mock(PlatformTransactionManager.class));
		ReflectionTestUtils.setField(service, "nfcFileNameService", nfcFileNameService);
	}

	@Test
	public void uploadStoresNfcName() throws IOException {
		InternalZipFile zip = mock(InternalZipFile.class);
		when(storageService.save(anyString(), anyString(), any())).thenReturn("s3");

		service.uploadFile(zip, device(), NFD_NAME, TYPE, null);

		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());
		assertEquals(NFC_NAME, saved.getValue().name);
		ArgumentCaptor<String> storageKey = ArgumentCaptor.forClass(String.class);
		verify(storageService).save(anyString(), storageKey.capture(), eq(zip));
		assertEquals(service.storageFileName(saved.getValue()), storageKey.getValue());
		assertTrue(storageKey.getValue().contains(NFC_NAME));
	}

	@Test
	public void deleteStoresNfcName() {
		service.deleteFile(NFD_NAME, TYPE, null, null, device());

		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());
		assertEquals(NFC_NAME, saved.getValue().name);
		verify(shareFileService).deleteShareFile(NFC_NAME, 1);
	}

	private static CloudUserDevice device() {
		CloudUserDevice dev = new CloudUserDevice();
		dev.id = 7;
		dev.userid = 1;
		return dev;
	}
}
