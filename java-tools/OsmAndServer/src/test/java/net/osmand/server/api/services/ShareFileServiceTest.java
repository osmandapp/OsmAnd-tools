package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.Before;
import org.junit.Test;

import net.osmand.server.api.repo.ShareFileRepository;
import net.osmand.server.api.repo.ShareFileRepository.ShareFile;

public class ShareFileServiceTest {

	private static final int OWNER_ID = 1;
	private static final String GPX = "GPX";

	private final ShareFileRepository repository = mock(ShareFileRepository.class);
	private final ShareFileService service = new ShareFileService();

	@Before
	public void setUp() {
		service.shareFileRepository = repository;
	}

	@Test
	public void movesShareToFreeName() {
		ShareFile share = new ShareFile();
		share.ownerid = OWNER_ID;
		share.filepath = "Folder/a.gpx";
		share.name = "a.gpx";
		share.type = GPX;
		when(repository.findByOwneridAndFilepath(OWNER_ID, "Folder/a.gpx")).thenReturn(share);

		service.renameShareFile("Folder/a.gpx", "Other/b.gpx", GPX, OWNER_ID);

		assertEquals("Other/b.gpx", share.filepath);
		assertEquals("b.gpx", share.name);
		verify(repository).saveAndFlush(share);
		verify(repository, never()).delete(any());
	}
}
