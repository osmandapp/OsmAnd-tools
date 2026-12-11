package net.osmand.server.api.operation.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.Before;
import org.junit.Test;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;

import net.osmand.server.api.operation.impl.AbstractFileFixOperation.Params;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.services.NfcFileNameService;
import net.osmand.server.api.services.ShareFileService;
import net.osmand.server.api.services.StorageService;
import net.osmand.server.api.services.UserdataService;

public class FixNfcNamesOperationTest {

	private static final String NFC_NAME = "favorites-Köln-Test.gpx";
	private static final String NFD_NAME = "favorites-Köln-Test.gpx";
	private static final String TYPE = UserdataService.FILE_TYPE_FAVOURITES;
	private static final String GPX = UserdataService.FILE_TYPE_GPX;
	private static final String NFC_TRACK = "Köln-Test.gpx";
	private static final String NFD_TRACK = "Köln-Test.gpx";
	private static final String TRACKS_FOLDER = "/tracks/";
	private static final Params REAL_RUN = new Params(null, false, null, null, null, null, null, null, null, null);
	private static final Params TEST_RUN = new Params(null, true, null, null, null, null, null, null, null, null);

	private UserdataService userdataService;
	private CloudUserFilesRepository filesRepository;
	private ShareFileService shareFileService;
	private FixNfcNamesOperation operation;

	@Before
	public void setUp() {
		userdataService = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		ReflectionTestUtils.setField(userdataService, "filesRepository", filesRepository);
		NfcFileNameService nfcFileNameService = new NfcFileNameService();
		ReflectionTestUtils.setField(nfcFileNameService, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(nfcFileNameService, "transactionManager", mock(PlatformTransactionManager.class));
		shareFileService = mock(ShareFileService.class);
		operation = new FixNfcNamesOperation(mock(CloudUsersRepository.class), filesRepository, userdataService,
				mock(StorageService.class), shareFileService, nfcFileNameService);
	}

	@Test
	public void renameKeepsStorageKeyOfOldName() throws IOException {
		UserFile file = nfdVersionInCloud(591L);
		String oldKey = userdataService.storageFileName(file);

		assertTrue(operation.fix(file, REAL_RUN));

		assertEquals(NFC_NAME, file.name);
		assertEquals(oldKey, file.storagename);
		assertEquals(oldKey, userdataService.storageFileName(file));
		verify(filesRepository).save(file);
	}

	@Test
	public void renameOfDeletedVersionLeavesStorageKeyEmpty() throws IOException {
		UserFile file = nfdVersionInCloud(-1L);

		assertTrue(operation.fix(file, REAL_RUN));

		assertEquals(NFC_NAME, file.name);
		assertNull(file.storagename);
	}

	@Test
	public void infoKeepsTrackPathWhileTrackHasNonNfcName() throws IOException {
		UserFile info = nfdInfoInCloud();
		when(filesRepository.existsByUseridAndNameAndType(1, NFD_TRACK, GPX)).thenReturn(true);

		assertTrue(operation.fix(info, REAL_RUN));

		assertEquals(NFC_TRACK + UserdataService.INFO_EXT, info.name);
		assertEquals(TRACKS_FOLDER + NFD_TRACK, getInfoTrackPath(info));
	}

	@Test
	public void infoGetsNfcTrackPathOnceTrackIsNfc() throws IOException {
		UserFile info = nfdInfoInCloud();
		when(filesRepository.updateContent(anyLong(), any(), anyLong(), anyLong())).thenReturn(1);

		assertTrue(operation.fix(info, REAL_RUN));

		assertEquals(NFC_TRACK + UserdataService.INFO_EXT, info.name);
		assertEquals(TRACKS_FOLDER + NFC_TRACK, getInfoTrackPath(info));
	}

	@Test
	public void pairIsKeptWhenDeletedFormHasNewerContent() throws IOException {
		UserFile deletion = version(NFD_NAME, 30, -1L);
		inCloud(NFD_NAME, deletion, version(NFD_NAME, 20, 10L));
		inCloud(NFC_NAME, version(NFC_NAME, 10, 10L));

		for (Params params : List.of(TEST_RUN, REAL_RUN)) {
			assertTrue(operation.fix(deletion, params));
			assertEquals(TYPE + " kept for review, deleted form has newer content", operation.tag(deletion));
		}

		assertEquals(NFD_NAME, deletion.name);
		verify(filesRepository, never()).deleteAll(any());
		verify(filesRepository, never()).save(any());
	}

	@Test
	public void deletionNewerThanLiveFormIsDropped() throws IOException {
		UserFile deletion = version(NFD_NAME, 30, -1L);
		UserFile oldContent = version(NFD_NAME, 10, 10L);
		inCloud(NFD_NAME, deletion, oldContent);
		inCloud(NFC_NAME, version(NFC_NAME, 20, 10L));

		assertTrue(operation.fix(deletion, REAL_RUN));

		verify(filesRepository).deleteAll(Set.of(deletion));
		assertEquals(NFC_NAME, oldContent.name);
	}

	@Test
	public void shareLinkMovesFromOldName() throws IOException {
		UserFile nfdFile = nfdVersionInCloud(591L);

		assertTrue(operation.fix(nfdFile, REAL_RUN));

		verify(shareFileService).renameShareFile(NFD_NAME, NFC_NAME, 1);
	}

	private void inCloud(String name, UserFile... versions) {
		when(filesRepository.findAllByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, name, TYPE)).thenReturn(List.of(versions));
	}

	private static UserFile version(String name, long time, long filesize) {
		UserFile file = new UserFile();
		file.id = name.hashCode() + time;
		file.userid = 1;
		file.type = TYPE;
		file.name = name;
		file.updatetime = new Date(time);
		file.filesize = filesize;
		return file;
	}

	private UserFile nfdInfoInCloud() throws IOException {
		byte[] json = ("{\"type\":\"GPX\",\"file\":\"" + TRACKS_FOLDER + NFD_TRACK + "\"}").getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream gzipped = new ByteArrayOutputStream();
		try (GZIPOutputStream out = new GZIPOutputStream(gzipped)) {
			out.write(json);
		}
		UserFile info = new UserFile();
		info.id = 2;
		info.userid = 1;
		info.type = GPX;
		info.name = NFD_TRACK + UserdataService.INFO_EXT;
		info.updatetime = new Date(1_794_486_051_979L);
		info.storage = StorageService.LOCAL_STORAGE;
		info.data = gzipped.toByteArray();
		info.filesize = (long) json.length;
		when(filesRepository.findAllByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, info.name, GPX)).thenReturn(List.of(info));
		return info;
	}

	private static String getInfoTrackPath(UserFile info) throws IOException {
		try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(info.data))) {
			return new ObjectMapper().readTree(in).path(UserdataService.INFO_FILE_FIELD).textValue();
		}
	}

	private UserFile nfdVersionInCloud(long filesize) {
		UserFile file = new UserFile();
		file.userid = 1;
		file.type = TYPE;
		file.name = NFD_NAME;
		file.updatetime = new Date(1_794_486_051_979L);
		file.filesize = filesize;
		when(filesRepository.findAllByUseridAndNameAndTypeOrderByUpdatetimeDesc(1, NFD_NAME, TYPE)).thenReturn(List.of(file));
		return file;
	}
}
