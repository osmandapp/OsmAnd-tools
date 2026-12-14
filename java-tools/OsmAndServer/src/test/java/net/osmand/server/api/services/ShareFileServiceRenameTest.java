package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Date;

import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;

import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.api.repo.ShareFileRepository;
import net.osmand.server.api.repo.ShareFileRepository.ShareFile;
import net.osmand.server.api.repo.ShareFileRepository.ShareFilesAccess;

public class ShareFileServiceRenameTest {

	private static final int OWNER_ID = 1;
	private static final String GPX = "GPX";
	private static final String FAVOURITES = "FAVOURITES";

	private final ShareFileRepository repository = mock(ShareFileRepository.class);
	private final ShareFileService service = new ShareFileService();

	@Before
	public void setUp() {
		service.shareFileRepository = repository;
	}

	@Test
	public void movesShareToFreeName() {
		ShareFile share = share("Folder/a.gpx", false);
		when(repository.findByOwneridAndFilepath(OWNER_ID, "Folder/a.gpx")).thenReturn(share);

		service.renameShareFile("Folder/a.gpx", "Other/b.gpx", GPX, OWNER_ID);

		assertEquals("Other/b.gpx", share.filepath);
		assertEquals("b.gpx", share.name);
		verify(repository).saveAndFlush(share);
		verify(repository, never()).delete(any());
	}

	@Test
	public void replacesStaleShareOnNewName() {
		ShareFile renamed = share("a.gpx", true);
		addAccess(renamed, 7);
		ShareFile overwritten = share("b.gpx", false);
		addAccess(overwritten, 8);
		when(repository.findByOwneridAndFilepath(OWNER_ID, "a.gpx")).thenReturn(renamed);
		when(repository.findByOwneridAndFilepath(OWNER_ID, "b.gpx")).thenReturn(overwritten);

		service.renameShareFile("a.gpx", "b.gpx", GPX, OWNER_ID);

		InOrder order = inOrder(repository);
		order.verify(repository).delete(overwritten);
		order.verify(repository).flush();
		order.verify(repository).saveAndFlush(renamed);
		verify(repository, never()).delete(renamed);
		assertEquals("b.gpx", renamed.filepath);
		assertEquals(1, renamed.accessRecords.size());
		assertEquals(7, renamed.accessRecords.get(0).user.id);
	}

	@Test
	public void unsharedFileRemovesStaleShareOnNewName() {
		ShareFile overwritten = share("b.gpx", true);
		when(repository.findByOwneridAndFilepath(OWNER_ID, "b.gpx")).thenReturn(overwritten);

		service.renameShareFile("a.gpx", "b.gpx", GPX, OWNER_ID);

		verify(repository).delete(overwritten);
		verify(repository, never()).saveAndFlush(any(ShareFile.class));
	}

	@Test
	public void shareOfAnotherTypeOnNewNameIsKept() {
		ShareFile favorites = share("favorites-Home.gpx", true);
		favorites.type = FAVOURITES;
		when(repository.findByOwneridAndFilepath(OWNER_ID, "favorites-Home.gpx")).thenReturn(favorites);

		service.renameShareFile("trip.gpx", "favorites-Home.gpx", GPX, OWNER_ID);

		verify(repository, never()).delete(any());
		verify(repository, never()).saveAndFlush(any(ShareFile.class));
	}

	@Test
	public void shareOfAnotherTypeOnOldNameIsNotMoved() {
		ShareFile favorites = share("favorites-Home.gpx", true);
		favorites.type = FAVOURITES;
		when(repository.findByOwneridAndFilepath(OWNER_ID, "favorites-Home.gpx")).thenReturn(favorites);

		service.renameShareFile("favorites-Home.gpx", "trip.gpx", GPX, OWNER_ID);

		assertEquals("favorites-Home.gpx", favorites.filepath);
		verify(repository, never()).saveAndFlush(any(ShareFile.class));
	}

	@Test
	public void sharedFileCannotMoveOntoShareOfAnotherType() {
		ShareFile favorites = share("favorites-Home.gpx", true);
		favorites.type = FAVOURITES;
		when(repository.findByOwneridAndFilepath(OWNER_ID, "favorites-Home.gpx")).thenReturn(favorites);
		when(repository.findByOwneridAndFilepath(OWNER_ID, "trip.gpx")).thenReturn(share("trip.gpx", true));

		assertTrue(service.isShareMoveBlocked("trip.gpx", "favorites-Home.gpx", GPX, OWNER_ID));
		assertFalse(service.isShareMoveBlocked("other.gpx", "favorites-Home.gpx", GPX, OWNER_ID));
		assertFalse(service.isShareMoveBlocked("trip.gpx", "free.gpx", GPX, OWNER_ID));
	}

	@Test
	public void keepsNamesWithoutShare() {
		service.renameShareFile("a.gpx", "b.gpx", GPX, OWNER_ID);

		verify(repository, never()).saveAndFlush(any(ShareFile.class));
		verify(repository, never()).delete(any());
	}

	private static ShareFile share(String filepath, boolean publicAccess) {
		ShareFile share = new ShareFile();
		share.ownerid = OWNER_ID;
		share.filepath = filepath;
		share.name = filepath.substring(filepath.lastIndexOf('/') + 1);
		share.type = "GPX";
		share.publicAccess = publicAccess;
		share.accessRecords = new ArrayList<>();

		return share;
	}

	private static void addAccess(ShareFile share, int userId) {
		CloudUser user = new CloudUser();
		user.id = userId;
		ShareFilesAccess access = new ShareFilesAccess();
		access.user = user;
		access.access = ShareFileService.PermissionType.READ.name();
		access.requestDate = new Date();
		share.addAccessRecord(access);
	}
}
