package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Date;
import java.util.List;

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
	private InternalZipFile zip;

	@Before
	public void setUp() throws IOException {
		service = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		storageService = mock(StorageService.class);
		shareFileService = mock(ShareFileService.class);
		zip = mock(InternalZipFile.class);
		when(storageService.save(anyString(), anyString(), any())).thenReturn("s3");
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
		UserFile saved = upload(device());

		assertEquals(NFC_NAME, saved.name);
		ArgumentCaptor<String> storageKey = ArgumentCaptor.forClass(String.class);
		verify(storageService).save(anyString(), storageKey.capture(), eq(zip));
		assertEquals(service.storageFileName(saved), storageKey.getValue());
		assertTrue(storageKey.getValue().contains(NFC_NAME));
	}

	@Test
	public void uploadFromAppleStoresNfcName() throws IOException {
		assertEquals(NFC_NAME, upload(device(UserdataService.BRAND_DEVICE_APPLE)).name);
	}

	@Test
	public void uploadFromAndroidKeepsSentName() throws IOException {
		assertEquals(NFD_NAME, upload(device("google")).name);
	}

	@Test
	public void uploadWithoutBrandKeepsSentName() throws IOException {
		assertEquals(NFD_NAME, upload(device(null)).name);
	}

	@Test
	public void uploadFromFixedAndroidStoresNfcName() throws IOException {
		assertEquals(NFC_NAME, upload(device("google"), true).name);
	}

	@Test
	public void deleteStoresNfcName() {
		service.deleteFile(NFD_NAME, TYPE, null, null, device(), false);

		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());
		assertEquals(NFC_NAME, saved.getValue().name);
		verify(shareFileService).deleteShareFile(NFC_NAME, 1);
	}

	@Test
	public void deleteFromOldAndroidMergesFormIntoOtherForm() {
		UserFile nfdFile = bothFormsInCloud();
		UserFile deletion = version(NFD_NAME, -1L);
		UserFile olderFile = version(NFD_NAME, 10L);
		when(filesRepository.findAllByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, NFD_NAME, TYPE))
				.thenReturn(List.of(nfdFile, deletion, olderFile));

		service.deleteFile(NFD_NAME, TYPE, null, null, device("google"), false);

		assertEquals(List.of(NFC_NAME, NFC_NAME, NFC_NAME), List.of(nfdFile.name, deletion.name, olderFile.name));
		verify(filesRepository, never()).saveAndFlush(any());
		verify(shareFileService).renameShareFile(NFD_NAME, NFC_NAME, 1);
	}

	@Test
	public void deleteFromOldAndroidMarksSentNameWithoutOtherForm() {
		service.deleteFile(NFD_NAME, TYPE, null, null, device("google"), false);

		assertEquals(List.of(NFD_NAME), deletedNames());
	}

	@Test
	public void deleteFromFixedAndroidDeletesEveryForm() {
		bothFormsInCloud();

		service.deleteFile(NFD_NAME, TYPE, null, null, device("google"), true);

		assertEquals(List.of(NFD_NAME, NFC_NAME), deletedNames());
	}

	@Test
	public void deleteFromAppleWithoutFlagDeletesEveryForm() {
		bothFormsInCloud();

		service.deleteFile(NFD_NAME, TYPE, null, null, device(UserdataService.BRAND_DEVICE_APPLE), false);

		assertEquals(List.of(NFD_NAME, NFC_NAME), deletedNames());
	}

	private UserFile bothFormsInCloud() {
		UserFile nfdFile = version(NFD_NAME, 10L);
		when(filesRepository.existsByUseridAndNameAndType(1, NFD_NAME, TYPE)).thenReturn(true);
		when(filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, NFD_NAME, TYPE)).thenReturn(nfdFile);
		when(filesRepository.findAllByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, NFD_NAME, TYPE)).thenReturn(List.of(nfdFile));
		when(filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, NFC_NAME, TYPE)).thenReturn(version(NFC_NAME, 10L));
		return nfdFile;
	}

	private static UserFile version(String name, long filesize) {
		UserFile file = new UserFile();
		file.userid = 1;
		file.type = TYPE;
		file.name = name;
		file.updatetime = new Date(10);
		file.filesize = filesize;
		return file;
	}

	private List<String> deletedNames() {
		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository, atLeastOnce()).saveAndFlush(saved.capture());
		return saved.getAllValues().stream().map(file -> file.name).toList();
	}

	private UserFile upload(CloudUserDevice dev) throws IOException {
		return upload(dev, false);
	}

	private UserFile upload(CloudUserDevice dev, boolean normalizeName) throws IOException {
		service.uploadFile(zip, dev, NFD_NAME, TYPE, null, normalizeName);
		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());
		return saved.getValue();
	}

	private static CloudUserDevice device() {
		return device(UserdataService.BRAND_DEVICE_WEB);
	}

	private static CloudUserDevice device(String brand) {
		CloudUserDevice dev = new CloudUserDevice();
		dev.id = 7;
		dev.userid = 1;
		dev.brand = brand;
		return dev;
	}
}
