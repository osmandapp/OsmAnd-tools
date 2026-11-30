package net.osmand.server.api.operation.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Date;
import java.util.List;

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
	private static final Params REAL_RUN = new Params(null, false, null, null, null, null, null, null, null, null);

	private UserdataService userdataService;
	private CloudUserFilesRepository filesRepository;
	private FixNfcNamesOperation operation;

	@Before
	public void setUp() {
		userdataService = new UserdataService();
		filesRepository = mock(CloudUserFilesRepository.class);
		NfcFileNameService nfcFileNameService = new NfcFileNameService();
		ReflectionTestUtils.setField(nfcFileNameService, "filesRepository", filesRepository);
		ReflectionTestUtils.setField(nfcFileNameService, "transactionManager", mock(PlatformTransactionManager.class));
		operation = new FixNfcNamesOperation(mock(CloudUsersRepository.class), filesRepository, userdataService,
				mock(StorageService.class), mock(ShareFileService.class), nfcFileNameService);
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
