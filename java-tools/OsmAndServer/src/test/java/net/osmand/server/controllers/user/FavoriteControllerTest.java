package net.osmand.server.controllers.user;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Set;

import org.junit.Before;
import org.junit.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpSession;

import net.osmand.server.api.services.FavoriteService;
import net.osmand.server.api.services.GpxService;
import net.osmand.server.controllers.pub.UserSessionResources;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import okio.Buffer;

public class FavoriteControllerTest {

    private static final String DEFAULT_FILE = "favorites.gpx";
    private static final String NEW_FILE = "favorites-Rename test.gpx";
    private static final String NEW_NAME = "Rename test";
    private static final String DEFAULT_POINT = "<wpt lat=\"50\" lon=\"30\"><name>P1</name></wpt>";
    private static final long UPDATETIME = 1L;

    private FavoriteService favoriteService;
    private FavoriteController controller;

    @Before
    public void setUp() {
        favoriteService = mock(FavoriteService.class);
        controller = new FavoriteController();
        controller.favoriteService = favoriteService;
        controller.gpxService = new GpxService();
        controller.sessionResources = new UserSessionResources();
    }

    @Test
    public void renameDefaultGroupMovesItsPoints() throws IOException {
        assertRenamed(loadFile(DEFAULT_POINT), "");
    }

    @Test
    public void renameDefaultGroupSentAsFavorites() throws IOException {
        assertRenamed(loadFile(DEFAULT_POINT), "favorites");
    }

    @Test
    public void renameOnlyGroupSentByFileName() throws IOException {
        assertRenamed(loadFile(point("A/B: C")), "A_%_B: C");
    }

    @Test
    public void renameMissingGroupOfSeveralReturnsMessage() throws IOException {
        GpxFile file = loadFile(point("Cafe") + point("Shop"));

        assertGroupNotFound(file, "Trip");
        assertEquals(Set.of("Cafe", "Shop"), file.getPointsGroups().keySet());
    }

    @Test
    public void renameGroupOfEmptyFileReturnsMessage() throws IOException {
        assertGroupNotFound(loadFile(""), "");
    }

    private void assertRenamed(GpxFile file, String oldName) throws IOException {
        when(favoriteService.renameFavFolder(any(), any(), any(), any())).thenReturn(ResponseEntity.ok("ok"));

        ResponseEntity<String> response = rename(file, oldName);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(Set.of(NEW_NAME), file.getPointsGroups().keySet());
        assertEquals(NEW_NAME, file.getPointsList().get(0).getCategory());
        verify(favoriteService).renameFavFolder(eq(DEFAULT_FILE), eq(NEW_FILE), any(), any());
    }

    private void assertGroupNotFound(GpxFile file, String oldName) throws IOException {
        ResponseEntity<String> response = rename(file, oldName);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals(FavoriteService.ERROR_GROUP_NOT_FOUND_MSG, response.getBody());
        verify(favoriteService, never()).renameFavFolder(any(), any(), any(), any());
    }

    private ResponseEntity<String> rename(GpxFile file, String oldName) throws IOException {
        when(favoriteService.createGpxFile(eq(DEFAULT_FILE), any(), eq(UPDATETIME), any())).thenReturn(file);

        return controller.renameGroup(oldName, NEW_NAME, DEFAULT_FILE, NEW_FILE, UPDATETIME, new MockHttpSession());
    }

    private static String point(String group) {
        return "<wpt lat=\"50\" lon=\"30\"><name>P1</name><type>" + group + "</type></wpt>";
    }

    private static GpxFile loadFile(String points) {
        String gpx = "<gpx version=\"1.1\" xmlns=\"http://www.topografix.com/GPX/1/1\">" + points + "</gpx>";
        GpxFile file = GpxUtilities.INSTANCE.loadGpxFile(new Buffer().writeUtf8(gpx));
        assertNull(file.getError());

        return file;
    }
}
