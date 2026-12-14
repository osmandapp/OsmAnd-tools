package net.osmand.server.api.services;

import static net.osmand.server.api.services.SmartFolderService.GENERAL_SETTINGS_JSON_FILE;
import static net.osmand.server.api.services.UserdataService.FILE_TYPE_GLOBAL;
import static net.osmand.server.api.services.UserdataService.FILE_TYPE_GPX;
import static net.osmand.server.api.services.WebUserdataService.INFO_DATA_JSON;
import static net.osmand.server.api.services.UserFileTestData.file;
import static net.osmand.server.api.services.UserFileTestData.gzip;
import static net.osmand.shared.gpx.SmartFolderHelper.TRACK_FILTERS_SETTINGS_PREF;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Date;
import java.util.List;

import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;
import org.springframework.test.util.ReflectionTestUtils;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;

import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;
import net.osmand.shared.gpx.GpxParameter;
import net.osmand.shared.gpx.SmartFolderHelper;
import net.osmand.shared.gpx.TrackItem;

public class SmartFolderServiceInfoTest {

	private static final int USER_ID = 1;
	private static final String TRACK = "Folder/walk.gpx";

	private final UserdataService userdataService = mock(UserdataService.class);
	private final SmartFolderService service = new SmartFolderService();

	@Before
	public void setUp() throws IOException {
		ReflectionTestUtils.setField(service, "userDataService", userdataService);
		ReflectionTestUtils.setField(service, "webUserdataService", mock(WebUserdataService.class));

		UserFile settings = file(GENERAL_SETTINGS_JSON_FILE);
		settings.data = gzip(new JSONObject()
				.put(TRACK_FILTERS_SETTINGS_PREF, "[{\"folderName\":\"All tracks\",\"creationTime\":1}]")
				.toString());
		when(userdataService.getLastFileVersion(USER_ID, GENERAL_SETTINGS_JSON_FILE, FILE_TYPE_GLOBAL)).thenReturn(settings);

		UserFile track = file(TRACK);
		track.clienttime = new Date(1700000000000L);
		UserFilesResults files = new UserFilesResults();
		files.uniqueFiles = List.of(new UserFileNoData(track));
		when(userdataService.generateFiles(anyInt(), any(), anyBoolean(), anyBoolean(), any())).thenReturn(files);
	}

	@Test
	public void infoThatIsNotObjectLeavesTrackWithoutAppearance() {
		info(new JsonArray());

		TrackItem item = onlyTrack(service.initSmartFolderHelper(USER_ID));

		assertEquals(TRACK, item.getFile().path());
		assertNull(item.getDataItem().getParameter(GpxParameter.COLOR));
	}

	@Test
	public void appearanceThatIsNotValueIsSkipped() {
		JsonObject appearance = new JsonObject();
		appearance.add("color", JsonNull.INSTANCE);
		appearance.add("width", new JsonObject());
		info(appearance);

		TrackItem item = onlyTrack(service.initSmartFolderHelper(USER_ID));

		assertNull(item.getDataItem().getParameter(GpxParameter.COLOR));
		assertNull(item.getDataItem().getParameter(GpxParameter.WIDTH));
	}

	@Test
	public void infoObjectSetsTrackColor() {
		JsonObject appearance = new JsonObject();
		appearance.addProperty("color", "#ff0000");
		info(appearance);

		TrackItem item = onlyTrack(service.initSmartFolderHelper(USER_ID));

		assertEquals(0xffff0000, (int) item.getDataItem().getParameter(GpxParameter.COLOR));
	}

	private void info(JsonElement data) {
		UserFile info = file(TRACK + ".info");
		info.details = new JsonObject();
		info.details.add(INFO_DATA_JSON, data);
		when(userdataService.getLastFileVersion(eq(USER_ID), eq(TRACK + ".info"), eq(FILE_TYPE_GPX))).thenReturn(info);
	}

	private static TrackItem onlyTrack(SmartFolderHelper helper) {
		List<TrackItem> items = helper.getSmartFolder("All tracks").getTrackItems();
		assertEquals(1, items.size());

		return items.get(0);
	}
}
