package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.zip.GZIPInputStream;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.services.StorageService.InternalZipFile;

public class UserdataServiceNfcNameTest {

	private static final String TRACK = "Köln/Köln.gpx";

	private UserdataService service;
	private CloudUserFilesRepository filesRepository;

	@Before
	public void setUp() {
		service = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		StorageService storageService = mock(StorageService.class);
		when(storageService.storeLocally()).thenReturn(true);
		NfcFileNameService nfcFileNameService = new NfcFileNameService();
		ReflectionTestUtils.setField(nfcFileNameService, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(service, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(service, "storageService", storageService);
		ReflectionTestUtils.setField(service, "nfcFileNameService", nfcFileNameService);
	}

	@Test
	public void trackFromAppleIsStoredInNfc() throws IOException {
		assertEquals(nfc(TRACK), upload(nfd(TRACK), "<gpx/>").name);
	}

	@Test
	public void trackFromAppleKeepsNfdNameAlreadyInCloud() throws IOException {
		when(filesRepository.existsByUseridAndNameAndType(1, nfd(TRACK), UserdataService.FILE_TYPE_GPX)).thenReturn(true);

		assertEquals(nfd(TRACK), upload(nfd(TRACK), "<gpx/>").name);
	}

	@Test
	public void infoFromAppleFollowsNfcTrackWithItsPath() throws IOException {
		UserFile saved = upload(nfd(TRACK) + UserdataService.INFO_EXT, infoJson(nfd(TRACK)));

		assertEquals(nfc(TRACK) + UserdataService.INFO_EXT, saved.name);
		assertEquals(infoJson(nfc(TRACK)), unzip(saved.data));
	}

	private UserFile upload(String name, String content) throws IOException {
		CloudUserDevice dev = new CloudUserDevice();
		dev.userid = 1;
		dev.brand = UserdataService.BRAND_DEVICE_APPLE;
		InternalZipFile zipfile = InternalZipFile.buildFromBytes(content.getBytes(StandardCharsets.UTF_8));
		service.uploadFile(zipfile, dev, name, UserdataService.FILE_TYPE_GPX, null);
		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());

		return saved.getValue();
	}

	private static String unzip(byte[] data) throws IOException {
		try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(data))) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}

	private static String infoJson(String track) {
		return "{\"file\":\"" + ("/tracks/" + track).replace("/", "\\/") + "\"}";
	}

	private static String nfc(String text) {
		return Normalizer.normalize(text, Normalizer.Form.NFC);
	}

	private static String nfd(String text) {
		return Normalizer.normalize(text, Normalizer.Form.NFD);
	}
}
