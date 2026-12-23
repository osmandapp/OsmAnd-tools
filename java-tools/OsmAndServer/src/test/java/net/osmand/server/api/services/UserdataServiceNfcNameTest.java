package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.Set;
import java.util.zip.GZIPInputStream;

import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;

import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.services.StorageService.InternalZipFile;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import net.osmand.shared.gpx.primitives.WptPt;
import okio.Okio;

public class UserdataServiceNfcNameTest {

	private static final String TRACK = "Köln/Köln.gpx";
	private static final String GROUP = "Köln";
	private static final String POINT = "Café am Dom";

	private UserdataService service;
	private CloudUserFilesRepository filesRepository;
	private StorageService storageService;
	private String savedContent;

	@Before
	public void setUp() throws IOException {
		service = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		storageService = mock(StorageService.class);
		when(storageService.save(anyString(), anyString(), any())).thenAnswer(invocation -> {
			savedContent = readContent(invocation.getArgument(2));

			return "s3";
		});
		ReflectionTestUtils.setField(service, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(service, "storageService", storageService);
		NfcFileNameService nfcFileNameService = new NfcFileNameService();
		ReflectionTestUtils.setField(nfcFileNameService, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(nfcFileNameService, "gpxService", new GpxService());
		ReflectionTestUtils.setField(service, "nfcFileNameService", nfcFileNameService);
	}

	@Test
	public void trackFromAppleIsStoredInNfc() throws IOException {
		assertEquals(nfc(TRACK), upload(nfd(TRACK), UserdataService.FILE_TYPE_GPX, "<gpx/>").name);
	}

	@Test
	public void infoFromAppleFollowsNfcTrackWithItsPath() throws IOException {
		UserFile saved = upload(nfd(TRACK) + UserdataService.INFO_EXT, UserdataService.FILE_TYPE_GPX, infoJson(nfd(TRACK)));

		assertEquals(nfc(TRACK) + UserdataService.INFO_EXT, saved.name);
		assertEquals(infoJson(nfc(TRACK)), savedContent);
	}

	@Test
	public void favoritesFromAppleGetGroupInNfc() throws IOException {
		UserFile saved = upload(favoritesName(nfd(GROUP)), UserdataService.FILE_TYPE_FAVOURITES, favoritesGpx(nfd(GROUP)));

		assertEquals(favoritesName(nfc(GROUP)), saved.name);
		GpxFile gpxFile = GpxUtilities.INSTANCE.loadGpxFile(Okio.source(new ByteArrayInputStream(savedContent.getBytes(StandardCharsets.UTF_8))));
		assertEquals(Set.of(nfc(GROUP)), gpxFile.getPointsGroups().keySet());
		assertEquals(nfc(GROUP), gpxFile.getPointsGroups().get(nfc(GROUP)).getName());
		WptPt point = gpxFile.getPointsList().get(0);
		assertEquals(nfc(GROUP), point.getCategory());
		assertEquals(nfd(POINT), point.getName());
	}

	private UserFile upload(String name, String type, String content) throws IOException {
		CloudUserDevice dev = new CloudUserDevice();
		dev.id = 7;
		dev.userid = 1;
		dev.brand = UserdataService.BRAND_DEVICE_APPLE;
		service.uploadFile(InternalZipFile.buildFromBytes(content.getBytes(StandardCharsets.UTF_8)), dev, name, type, null);
		ArgumentCaptor<UserFile> saved = ArgumentCaptor.forClass(UserFile.class);
		verify(filesRepository).saveAndFlush(saved.capture());

		return saved.getValue();
	}

	private static String readContent(InternalZipFile zip) throws IOException {
		try (InputStream in = new GZIPInputStream(zip.getInputStream())) {
			return new String(in.readAllBytes(), StandardCharsets.UTF_8);
		}
	}

	private static String infoJson(String track) {
		return "{\"file\":\"" + ("/tracks/" + track).replace("/", "\\/") + "\"}";
	}

	private static String favoritesName(String group) {
		return "favorites-" + group + ".gpx";
	}

	private static String favoritesGpx(String group) {
		return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
				+ "<gpx version=\"1.1\" xmlns=\"http://www.topografix.com/GPX/1/1\""
				+ " xmlns:osmand=\"https://osmand.net/docs/technical/osmand-file-formats/osmand-gpx\">"
				+ "<wpt lat=\"50.9413\" lon=\"6.9583\"><name>" + nfd(POINT) + "</name><type>" + group + "</type></wpt>"
				+ "<extensions><osmand:points_groups><group name=\"" + group + "\" color=\"#ff0000\"/></osmand:points_groups></extensions>"
				+ "</gpx>";
	}

	private static String nfc(String text) {
		return Normalizer.normalize(text, Normalizer.Form.NFC);
	}

	private static String nfd(String text) {
		return Normalizer.normalize(text, Normalizer.Form.NFD);
	}
}
