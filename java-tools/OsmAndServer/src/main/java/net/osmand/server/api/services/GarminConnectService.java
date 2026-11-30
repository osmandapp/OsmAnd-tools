package net.osmand.server.api.services;

import com.google.gson.*;
import jakarta.annotation.Nullable;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.GarminUserConnectionRepository;
import net.osmand.server.utils.GarminFitToGpxParser;
import net.osmand.server.utils.exception.OsmAndPublicApiException;
import net.osmand.shared.KException;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import net.osmand.shared.gpx.primitives.Track;
import net.osmand.shared.io.KFile;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import okio.Okio;
import okio.Source;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import static net.osmand.server.api.services.UserdataService.FILE_TYPE_GPX;
import static net.osmand.server.api.services.UserdataService.EMPTY_FILE_NAME;

@Service
public class GarminConnectService {

	private static final Log LOG = LogFactory.getLog(GarminConnectService.class);

	@Autowired
	private CloudUserDevicesRepository devicesRepository;

	@Autowired
	private UserdataService userdataService;

	@Autowired
	private NfcFileNameService nfcFileNameService;

	@Autowired
	private CloudUserFilesRepository cloudUserFilesRepository;

	@Autowired
	private GarminUserConnectionRepository garminUserConnectionRepository;

	@Value("${GARMIN_CLIENT_ID:}")
	private String clientId;

	@Value("${GARMIN_CLIENT_SECRET:}")
	private String clientSecret;

	@Value("${GARMIN_REDIRECT_URI:}")
	private String redirectUri;

	@Value("${GARMIN_SUCCESS_REDIRECT:}")
	private String successRedirect;

	public String getClientId() {
		return clientId;
	}

	public String getRedirectUri() {
		return redirectUri;
	}

	public String getSuccessRedirect() {
		return successRedirect;
	}

	public boolean isOAuthConfigured() {
		return clientId != null && !clientId.isBlank()
				&& clientSecret != null && !clientSecret.isBlank()
				&& redirectUri != null && !redirectUri.isBlank();
	}

	public static final String AUTH_URL = "https://connect.garmin.com/oauth2Confirm";
	public static final String TOKEN_URL = "https://diauth.garmin.com/di-oauth2-service/oauth/token";
	public static final String USER_ID_URL = "https://apis.garmin.com/wellness-api/rest/user/id";
	public static final String USER_PERMISSIONS_URL = "https://apis.garmin.com/wellness-api/rest/user/permissions";
	private static final String PARTNER_REGISTRATION_URL = "https://apis.garmin.com/wellness-api/rest/user/registration";
	private static final String BACKFILL_ACTIVITIES_URL = "https://apis.garmin.com/wellness-api/rest/backfill/activities";


	private static final String JSON_PERMISSIONS = "permissions";
	private static final String JSON_ACTIVITY_FILES = "activityFiles";
	private static final String JSON_USER_PERMISSIONS_CHANGE = "userPermissionsChange";
	private static final String JSON_DEREGISTRATIONS = "deregistrations";
	private static final String JSON_USER_ID = "userId";
	private static final String JSON_ACCESS_TOKEN = "access_token";
	private static final String JSON_REFRESH_TOKEN = "refresh_token";
	private static final String JSON_EXPIRES_IN = "expires_in";

	private static final String PERM_HISTORICAL_DATA_EXPORT = "HISTORICAL_DATA_EXPORT";
	private static final String PERM_ACTIVITY_EXPORT = "ACTIVITY_EXPORT";

	private static final Pattern SAFE_GARMIN_SUMMARY_ID = Pattern.compile("^[a-zA-Z0-9._-]+$");
	private static final Pattern NON_FILE_SAFE_ACTIVITY_NAME = Pattern.compile("[^a-zA-Z0-9._-]+");
	private static final int MAX_ACTIVITY_NAME_PREFIX_LEN = 100;
	private static final String GPX_FOLDER_GARMIN = "Garmin Connect";

	private static final String GARMIN_ACTIVITY_FILE_TYPE_FIT = "FIT";
	private static final String GARMIN_ACTIVITY_FILE_TYPE_GPX = "GPX";

	public static final int GARMIN_ACTIVITY_TYPES_VERSION = 1;

	public static final Set<String> GARMIN_TRACK_ACTIVITY_TYPES = Set.of(
			"BMX",
			"BOARD",
			"BIKING",
			"CYCLOCROSS",
			"CYCLING",
			"E_BIKE",
			"HIKING",
			"KAYAK",
			"MTB",
			"MULTI",
			"RIDE",
			"ROWING",
			"RUNNING",
			"RUN",
			"RUCKING",
			"SKATING",
			"SKIING",
			"SNOW",
			"SWIMMING",
			"TRACK",
			"WALKING");

	private static final long MAX_BACKFILL_RANGE_SEC = 30L * 24 * 3600;
	private static final int ACTIVITY_BACKFILL_DEFAULT_DAYS_BACK = 60;

	private static final Duration GARMIN_HTTP_TIMEOUT = Duration.ofSeconds(30);
	private static final Duration GARMIN_HTTP_LONG_TIMEOUT = Duration.ofSeconds(60);

	// for tests
	private static final long SEC_PER_DAY = 24L * 3600;
	private static final long backfillTestSingleDayStartUtcSec = -1L;

	private final HttpClient httpClient = HttpClient.newHttpClient();

	public GarminUserConnectionRepository.GarminUserConnection getConnectionOrNull(int userid) {
		return garminUserConnectionRepository.findByUserid(userid);
	}

	public boolean saveSelectedActivityTypes(int userid, @Nullable Set<String> selectedTypes) {
		GarminUserConnectionRepository.GarminUserConnection row = garminUserConnectionRepository.findByUserid(userid);
		if (row == null) {
			return false;
		}
		if (selectedTypes == null) {
			row.garminActivityTypes = allTypesJoined();
		} else if (selectedTypes.isEmpty()) {
			// User explicitly deselected everything — store empty string (not null)
			row.garminActivityTypes = "";
		} else {
			row.garminActivityTypes = selectedTypes.stream()
					.filter(GARMIN_TRACK_ACTIVITY_TYPES::contains)
					.sorted()
					.collect(java.util.stream.Collectors.joining(","));
		}
		garminUserConnectionRepository.save(row);
		return true;
	}

	public static String allTypesJoined() {
		return GARMIN_TRACK_ACTIVITY_TYPES.stream().sorted().collect(java.util.stream.Collectors.joining(","));
	}

	public enum PartnerDisconnectResult {
		OK,
		NOT_LINKED
	}

	public enum GarminLinkStatus {
		OK,
		TOKEN_EXCHANGE_FAILED,
		GARMIN_USER_ID_FAILED,
		CONFLICT
	}

	public record GarminLinkResult(GarminLinkStatus status, boolean historicalDataExport) {
	}

	public GarminLinkResult linkAfterAuthorization(int userid, String code, String codeVerifier)
			throws IOException, InterruptedException {
		JsonObject tokenJson = exchangeAuthorizationCode(code, codeVerifier, redirectUri);
		if (tokenJson == null) {
			return new GarminLinkResult(GarminLinkStatus.TOKEN_EXCHANGE_FAILED, false);
		}
		GarminUserConnectionRepository.GarminUserConnection row = garminUserConnectionRepository.findByUserid(userid);
		if (row == null) {
			row = new GarminUserConnectionRepository.GarminUserConnection();
			row.userid = userid;
			row.garminActivityTypes = allTypesJoined();
		}
		if (!applyTokenResponse(row, tokenJson)) {
			return new GarminLinkResult(GarminLinkStatus.TOKEN_EXCHANGE_FAILED, false);
		}

		String garminUserId = fetchGarminUserId(row.accessToken);
		if (garminUserId == null) {
			LOG.warn("Garmin OAuth: could not fetch Garmin user id for userid=" + userid);
			return new GarminLinkResult(GarminLinkStatus.GARMIN_USER_ID_FAILED, false);
		}

		GarminUserConnectionRepository.GarminUserConnection existing = garminUserConnectionRepository.findByGarminUserId(garminUserId);
		if (existing != null && existing.userid != userid) {
			return new GarminLinkResult(GarminLinkStatus.CONFLICT, false);
		}

		row.garminUserId = garminUserId;
		applyUserPermissionsFromGarmin(row);
		garminUserConnectionRepository.save(row);

		createGarminFolderIfAbsent(userid);

		LOG.info("Garmin linked for OsmAnd userid=" + userid);
		return new GarminLinkResult(GarminLinkStatus.OK, row.historicalDataExport);
	}

	private void createGarminFolderIfAbsent(int userid) {
		List<UserFile> existingFiles = cloudUserFilesRepository.findLatestFilesByFolderName(
				userid, GPX_FOLDER_GARMIN + "/", FILE_TYPE_GPX);
		boolean hasNonDeleted = existingFiles.stream().anyMatch(GarminConnectService::isNonDeletedCloudFile);
		if (hasNonDeleted) {
			return;
		}
		CloudUserDevicesRepository.CloudUserDevice dev =
				devicesRepository.findTopByUseridAndDeviceidOrderByUdpatetimeDesc(userid, UserdataService.TOKEN_DEVICE_WEB);
		if (dev == null) {
			LOG.warn("Garmin: no web device for userid=" + userid + ", skipping empty folder creation");
			return;
		}
		File tmp = null;
		try {
			tmp = File.createTempFile("garmin-folder-", ".gpx");
			String folderMarker = GPX_FOLDER_GARMIN + "/" + EMPTY_FILE_NAME;
			try (StorageService.InternalZipFile zip = StorageService.InternalZipFile.buildFromFileAndDelete(tmp)) {
				tmp = null;
				userdataService.validateUserForUpload(dev, FILE_TYPE_GPX, zip.getSize());
				userdataService.uploadFile(zip, dev, folderMarker, FILE_TYPE_GPX, System.currentTimeMillis());
			}
			LOG.info("Garmin: created empty folder marker '" + folderMarker + "' for userid=" + userid);
		} catch (OsmAndPublicApiException e) {
			LOG.warn("Garmin: skipped empty folder marker creation for userid=" + userid + " due to upload validation failure: " + e.getMessage());
		} catch (Exception e) {
			LOG.warn("Garmin: failed to create empty folder marker for userid=" + userid, e);
		} finally {
			if (tmp != null) {
				try {
					Files.deleteIfExists(tmp.toPath());
				} catch (IOException ignored) {
					tmp.deleteOnExit();
				}
			}
		}
	}

	// Refresh token lives 3 months and is reissued on every token response
	// When access token is expired, POST grant_type=refresh_token to token URL with last refresh.
	// ensureAccessTokenFresh calls this when current time has passed access_expires_time
	public boolean refreshAccessToken(GarminUserConnectionRepository.GarminUserConnection row) throws IOException, InterruptedException {
		if (row == null || row.refreshToken == null || row.refreshToken.isBlank()) {
			if (row != null) {
				LOG.warn("Garmin refresh skipped: no refresh_token for userid=" + row.userid);
			}
			return false;
		}
		String form = "grant_type=refresh_token"
				+ "&client_id=" + urlEncode(clientId)
				+ "&client_secret=" + urlEncode(clientSecret)
				+ "&refresh_token=" + urlEncode(row.refreshToken);
		HttpRequest req = HttpRequest.newBuilder()
				.uri(URI.create(TOKEN_URL))
				.timeout(GARMIN_HTTP_TIMEOUT)
				.header("Content-Type", "application/x-www-form-urlencoded")
				.POST(HttpRequest.BodyPublishers.ofString(form))
				.build();
		HttpResponse<String> res = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
		if (res.statusCode() / 100 != 2) {
			LOG.warn("Garmin refresh_token failed: HTTP " + res.statusCode() + " " + res.body());
			return false;
		}
		JsonObject tokenJson = new JsonParser().parse(res.body()).getAsJsonObject();
		if (!applyTokenResponse(row, tokenJson)) {
			return false;
		}
		garminUserConnectionRepository.save(row);
		return true;
	}

	public void applyUserPermissionsWebhookPayload(String body) {
		if (body == null || body.isBlank()) {
			return;
		}
		JsonElement root = new JsonParser().parse(body);
		if (!root.isJsonObject()) {
			return;
		}
		JsonObject obj = root.getAsJsonObject();
		JsonElement changes = obj.get(JSON_USER_PERMISSIONS_CHANGE);
		if (changes == null || !changes.isJsonArray()) {
			return;
		}
		for (JsonElement el : changes.getAsJsonArray()) {
			if (!el.isJsonObject()) {
				continue;
			}
			JsonObject entry = el.getAsJsonObject();
			String garminUserId = jsonObjectMemberAsString(entry, JSON_USER_ID);
			JsonElement perms = entry.get(JSON_PERMISSIONS);
			if (garminUserId == null || perms == null || !perms.isJsonArray()) {
				continue;
			}
			GarminUserConnectionRepository.GarminUserConnection conn = garminUserConnectionRepository.findByGarminUserId(garminUserId);
			if (conn == null) {
				continue;
			}
			applyGarminPermissionFlags(conn, permissionsToSet(perms.getAsJsonArray()));
			garminUserConnectionRepository.save(conn);
		}
	}

	public void applyDeregistrationsWebhookPayload(String body) {
		if (body == null || body.isBlank()) {
			return;
		}
		JsonElement root = new JsonParser().parse(body);
		if (!root.isJsonObject()) {
			return;
		}
		JsonObject obj = root.getAsJsonObject();
		JsonElement entries = obj.get(JSON_DEREGISTRATIONS);
		if (entries == null || !entries.isJsonArray()) {
			return;
		}
		for (JsonElement el : entries.getAsJsonArray()) {
			if (!el.isJsonObject()) {
				continue;
			}
			String garminUserId = jsonObjectMemberAsString(el.getAsJsonObject(), JSON_USER_ID);
			if (garminUserId == null) {
				continue;
			}
			GarminUserConnectionRepository.GarminUserConnection conn = garminUserConnectionRepository.findByGarminUserId(garminUserId);
			if (conn != null) {
				garminUserConnectionRepository.delete(conn);
				LOG.info("Garmin deregistration: removed link userid=" + conn.userid + " garminUserId=" + garminUserId);
			}
		}
	}

	public PartnerDisconnectResult partnerDisconnect(int userid) throws IOException, InterruptedException {
		GarminUserConnectionRepository.GarminUserConnection row = garminUserConnectionRepository.findByUserid(userid);
		if (row == null) {
			return PartnerDisconnectResult.NOT_LINKED;
		}
		if (!ensureAccessTokenFresh(row)) {
			LOG.warn("Garmin disconnect: token refresh failed for userid=" + userid);
		}
		HttpRequest del = HttpRequest.newBuilder()
				.uri(URI.create(PARTNER_REGISTRATION_URL))
				.timeout(GARMIN_HTTP_TIMEOUT)
				.header("Authorization", "Bearer " + row.accessToken)
				.DELETE()
				.build();
		HttpResponse<String> res = httpClient.send(del, HttpResponse.BodyHandlers.ofString());
		int code = res.statusCode();
		// 404: registration already gone on Garmin (user revoked, duplicate disconnect) — desired end state.
		if (code / 100 != 2 && code != 404) {
			LOG.warn("Garmin DELETE user/registration failed: HTTP " + code + " " + res.body());
		}
		garminUserConnectionRepository.deleteByUserid(userid);
		return PartnerDisconnectResult.OK;
	}

	// Get historical activities backfill for the user.
	// Garmin will prepare the data asynchronously and return 202 until it's ready, then return 200 with the same format as activity ping.
	// Backfill range is limited to 30 days per request, so we loop until we cover the whole desired range.
	public void runActivityBackfillForUser(int userid) throws IOException, InterruptedException {
		GarminUserConnectionRepository.GarminUserConnection row = garminUserConnectionRepository.findByUserid(userid);
		if (row == null || !row.historicalDataExport) {
			return;
		}
		if (!isOAuthConfigured()) {
			LOG.warn("Garmin backfill: OAuth client not configured");
			return;
		}
		if (!ensureAccessTokenFresh(row)) {
			LOG.warn("Garmin backfill: cannot refresh access token userid=" + userid);
			return;
		}
		long endSec;
		long startSec;
		if (backfillTestSingleDayStartUtcSec >= 0L) {
			startSec = backfillTestSingleDayStartUtcSec;
			endSec = startSec + SEC_PER_DAY - 1;
		} else {
			endSec = System.currentTimeMillis() / 1000L;
			startSec = endSec - ACTIVITY_BACKFILL_DEFAULT_DAYS_BACK * 24L * 3600L;
		}
		for (long wStart = startSec; wStart <= endSec; ) {
			long wEnd = Math.min(wStart + MAX_BACKFILL_RANGE_SEC - 1, endSec);
			String uri = BACKFILL_ACTIVITIES_URL
					+ "?summaryStartTimeInSeconds=" + wStart
					+ "&summaryEndTimeInSeconds=" + wEnd;
			HttpRequest req = HttpRequest.newBuilder()
					.uri(URI.create(uri))
					.timeout(GARMIN_HTTP_LONG_TIMEOUT)
					.header("Authorization", "Bearer " + row.accessToken)
					.GET()
					.build();
			HttpResponse<String> res = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
			int code = res.statusCode();
			// 202 accepted (async); 409 duplicate backfill for this range (Garmin API) — both OK to continue.
			if (code == 202 || code == 409) {
				LOG.info("Garmin backfill/activities: HTTP " + code + " range " + wStart + ".." + wEnd + " userid=" + userid);
			} else {
				LOG.warn("Garmin backfill/activities: HTTP " + code + " " + res.body());
			}
			wStart = wEnd + 1;
		}
	}

	// Process activity file ping from Garmin webhook.
	// The body contains an array of new or updated activity files with metadata and callback URLs to download the files.
	// We check permissions, skip unsupported activity types and already existing files, download FIT or GPX files, convert FIT to GPX (GPX is stored as-is), upload to user cloud storage.
	public void processActivityPingBody(String body) {
		if (body == null || body.isBlank()) {
			return;
		}
		JsonElement root = new JsonParser().parse(body);
		if (!root.isJsonObject()) {
			return;
		}
		JsonObject obj = root.getAsJsonObject();
		if (!obj.has(JSON_ACTIVITY_FILES) || !obj.get(JSON_ACTIVITY_FILES).isJsonArray()) {
			return;
		}
		Map<String, GarminUserConnectionRepository.GarminUserConnection> connByGarminUserId = new HashMap<>();
		Map<String, CloudUserDevicesRepository.CloudUserDevice> webDevByGarminUserId = new HashMap<>();
		for (JsonElement el : obj.getAsJsonArray(JSON_ACTIVITY_FILES)) {
			if (el.isJsonObject()) {
				processOneActivityFile(el.getAsJsonObject(), connByGarminUserId, webDevByGarminUserId);
			}
		}
	}

	public JsonArray extractPermissionsArray(String jsonBody) {
		JsonElement root = new JsonParser().parse(jsonBody);
		if (root.isJsonObject()) {
			JsonObject obj = root.getAsJsonObject();
			if (obj.has(JSON_PERMISSIONS) && obj.get(JSON_PERMISSIONS).isJsonArray()) {
				return obj.getAsJsonArray(JSON_PERMISSIONS);
			}
		} else if (root.isJsonArray()) {
			return root.getAsJsonArray();
		}
		LOG.warn("Garmin user permissions: expected object with \"permissions\" array or a JSON array");
		return null;
	}

	private boolean ensureAccessTokenFresh(GarminUserConnectionRepository.GarminUserConnection row) throws IOException, InterruptedException {
		if (row == null) {
			return false;
		}
		if (System.currentTimeMillis() < row.accessExpiresTime) {
			return true;
		}
		return refreshAccessToken(row);
	}

	private void processOneActivityFile(JsonObject o, Map<String, GarminUserConnectionRepository.GarminUserConnection> connByGarminUserId,
	                                    Map<String, CloudUserDevicesRepository.CloudUserDevice> webDevByGarminUserId) {
		// Check activity type and skip if not supported
		String garminActivityType = jsonObjectMemberAsString(o, "activityType");
		if (garminActivityType != null && GARMIN_TRACK_ACTIVITY_TYPES.stream().noneMatch(garminActivityType::contains)) {
			return;
		}
		// Check user
		String garminUserId = jsonObjectMemberAsString(o, JSON_USER_ID);
		String callbackUrl = jsonObjectMemberAsString(o, "callbackURL");
		if (callbackUrl == null || garminUserId == null) {
			LOG.warn("Garmin activityFiles: missing userId or callbackURL");
			return;
		}
		GarminUserConnectionRepository.GarminUserConnection conn = connByGarminUserId.computeIfAbsent(garminUserId,
				id -> garminUserConnectionRepository.findByGarminUserId(id));
		if (conn == null) {
			LOG.warn("Garmin activityFiles: no linked OsmAnd user for garminUserId=" + garminUserId);
			return;
		}
		if (garminActivityType != null && conn.garminActivityTypes != null) {
			if (conn.garminActivityTypes.isEmpty()) {
				return;
			}
			Set<String> allowed = new HashSet<>(List.of(conn.garminActivityTypes.split(",")));
			if (allowed.stream().noneMatch(garminActivityType::contains)) {
				return;
			}
		}
		// Check permissions
		if (!conn.activityExport) {
			LOG.warn("Garmin activityFiles: ACTIVITY_EXPORT not granted, userid=" + conn.userid + " garminUserId=" + garminUserId);
			return;
		}
		CloudUserDevicesRepository.CloudUserDevice dev = webDevByGarminUserId.computeIfAbsent(garminUserId,
				id -> devicesRepository.findTopByUseridAndDeviceidOrderByUdpatetimeDesc(conn.userid,
						UserdataService.TOKEN_DEVICE_WEB));
		if (dev == null) {
			LOG.warn("Garmin activityFiles: no web device for userid=" + conn.userid);
			return;
		}
		String fileType = jsonObjectMemberAsString(o, "fileType");
		if (!isGarminActivityFileTypeSupported(fileType)) {
			return;
		}
		// Check file name and skip if already exists in cloud
		String baseFileName = buildGarminActivityBaseFileName(o);
		if (baseFileName == null) {
			LOG.warn("Garmin activityFiles: missing or invalid summaryId / file base name");
			return;
		}
		String cloudName = nfcFileNameService.getStoredName(conn.userid, GPX_FOLDER_GARMIN + "/" + baseFileName + ".gpx", FILE_TYPE_GPX);
		UserFile latestCloud = cloudUserFilesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(
				conn.userid, cloudName, FILE_TYPE_GPX);
		if (isNonDeletedCloudFile(latestCloud)) {
			LOG.info("Garmin activityFiles: skip duplicate " + cloudName + " userid=" + conn.userid);
			return;
		}
		// Check access token and refresh if needed
		try {
			if (!ensureAccessTokenFresh(conn)) {
				LOG.warn("Garmin activityFiles: token refresh failed userid=" + conn.userid);
				return;
			}
		} catch (IOException | InterruptedException e) {
			reinterruptIfInterrupted(e);
			LOG.warn("Garmin activityFiles: token refresh error userid=" + conn.userid, e);
			return;
		}
		byte[] raw;
		try {
			raw = httpGetCallbackBytes(callbackUrl, conn.accessToken);
		} catch (IOException | InterruptedException e) {
			reinterruptIfInterrupted(e);
			LOG.warn("Garmin activityFiles: download failed baseFileName=" + baseFileName, e);
			return;
		}
		GpxFile gpx = gpxFileFromGarminActivityFile(raw, fileType, baseFileName, conn.userid);
		if (gpx == null) {
			LOG.warn("Garmin activityFiles: cannot parse activity file as " + fileType + " baseFileName=" + baseFileName + " userid=" + conn.userid);
			return;
		}
		File tmp = null;
		try {
			tmp = File.createTempFile("garmin-act-", ".gpx");
			KException werr = GpxUtilities.INSTANCE.writeGpxFile(new KFile(tmp.getAbsolutePath()), gpx);
			if (werr != null) {
				LOG.warn("Garmin activityFiles: GPX write failed userid=" + conn.userid + " " + werr.getMessage());
				return;
			}
			long clientTimeMs = gpx.getMetadata().getTime();
			if (clientTimeMs <= 0L) {
				clientTimeMs = System.currentTimeMillis();
			}
			try (StorageService.InternalZipFile zip = StorageService.InternalZipFile.buildFromFileAndDelete(tmp)) {
				tmp = null;
				userdataService.validateUserForUpload(dev, FILE_TYPE_GPX, zip.getSize());
				userdataService.uploadFile(zip, dev, cloudName, FILE_TYPE_GPX, clientTimeMs);
			}
			conn.lastGarminImportAt = System.currentTimeMillis();
			garminUserConnectionRepository.save(conn);
			LOG.info("Garmin activityFiles: stored " + fileType + " as GPX " + cloudName + " userid=" + conn.userid);
		} catch (OsmAndPublicApiException e) {
			LOG.warn("Garmin activityFiles: cloud upload rejected userid=" + conn.userid + " " + e.getMessage());
		} catch (Exception e) {
			LOG.warn("Garmin activityFiles: upload failed userid=" + conn.userid, e);
		} finally {
			if (tmp != null) {
				try {
					Files.deleteIfExists(tmp.toPath());
				} catch (IOException ignored) {
					LOG.info("Garmin activityFiles: failed to delete temp file " + tmp.getAbsolutePath());
					tmp.deleteOnExit();
				}
			}
		}
	}

	private static boolean isNonDeletedCloudFile(@Nullable UserFile latest) {
		return latest != null && latest.filesize != null && latest.filesize != -1L;
	}

	/**
	 * Garmin Activity Files may be FIT, TCX, or GPX per the API. Modern devices record natively in FIT;
	 * TCX is a legacy Training Center XML interchange format and is no longer the primary path.
	 * We only accept FIT and GPX since TCX is not widely used.
	 */
	private static boolean isGarminActivityFileTypeSupported(String fileType) {
		return GARMIN_ACTIVITY_FILE_TYPE_FIT.equals(fileType) || GARMIN_ACTIVITY_FILE_TYPE_GPX.equals(fileType);
	}

	private GpxFile gpxFileFromGarminActivityFile(byte[] raw, String fileType, String baseFileName, int userid) {
		if (raw == null || raw.length == 0) {
			LOG.warn("Garmin activityFiles: empty download userid=" + userid);
			return null;
		}
		if (GARMIN_ACTIVITY_FILE_TYPE_FIT.equals(fileType)) {
			GpxFile gpx = GarminFitToGpxParser.fromFitBytes(raw, baseFileName);
			if (gpx == null) {
				LOG.warn("Garmin activityFiles: FIT decode failed userid=" + userid);
			}
			return gpx;
		}
		if (GARMIN_ACTIVITY_FILE_TYPE_GPX.equals(fileType)) {
			try (Source source = Okio.source(new ByteArrayInputStream(raw))) {
				GpxFile gpx = GpxUtilities.INSTANCE.loadGpxFile(source);
				if (gpx.getError() != null) {
					LOG.warn("Garmin activityFiles: GPX invalid userid=" + userid + " baseFileName=" + baseFileName + " "
							+ gpx.getError().getMessage());
					return null;
				}
				gpx.getMetadata().setName(baseFileName);
				for (Track t : gpx.getTracks()) {
					t.setName(baseFileName);
				}
				return gpx;
			} catch (IOException e) {
				LOG.warn("Garmin activityFiles: GPX load IO userid=" + userid, e);
				return null;
			}
		}
		return null;
	}

	private static void reinterruptIfInterrupted(Exception e) {
		if (e instanceof InterruptedException) {
			Thread.currentThread().interrupt();
		}
	}

	private static String buildGarminActivityBaseFileName(JsonObject activityFilePingEntry) {
		String summaryId = jsonObjectMemberAsString(activityFilePingEntry, "summaryId");
		if (summaryId == null) {
			return null;
		}
		String sid = summaryId.trim();
		if (sid.endsWith("-file")) {
			sid = sid.substring(0, sid.length() - 5);
		}
		if (sid.length() > 200 || !SAFE_GARMIN_SUMMARY_ID.matcher(sid).matches()) {
			return null;
		}
		String activityName = jsonObjectMemberAsString(activityFilePingEntry, "activityName");
		String baseName = sid;
		if (activityName != null && !activityName.isBlank()) {
			String t = activityName.trim();
			// File-name safety: anything not [a-zA-Z0-9._-] becomes '_'
			t = NON_FILE_SAFE_ACTIVITY_NAME.matcher(t).replaceAll("_");
			// Collapse runs of '_' so we do not get long underscore sequences
			t = t.replaceAll("_+", "_");
			// Remove '_' at the start/end of the prefix (e.g. from leading punctuation replaced above)
			t = t.replaceAll("^_+|_+$", "");
			if (!t.isEmpty() && SAFE_GARMIN_SUMMARY_ID.matcher(t).matches()) {
				if (t.length() > MAX_ACTIVITY_NAME_PREFIX_LEN) {
					// After hard trim, drop '_' glued to the cut edge
					t = t.substring(0, MAX_ACTIVITY_NAME_PREFIX_LEN).replaceAll("_+$", "");
				}
				if (!t.isEmpty()) {
					baseName = t + "-" + sid;
				}
			}
		}
		return baseName;
	}

	private byte[] httpGetCallbackBytes(String url, String bearerAccessToken) throws IOException, InterruptedException {
		assertTrustedGarminActivityCallbackUrl(url);
		HttpRequest.Builder rb = HttpRequest.newBuilder()
				.uri(URI.create(url.trim()).normalize())
				.timeout(GARMIN_HTTP_LONG_TIMEOUT);
		if (bearerAccessToken != null && !bearerAccessToken.isBlank()) {
			rb.header("Authorization", "Bearer " + bearerAccessToken);
		}
		HttpRequest req = rb.GET().build();
		HttpResponse<byte[]> res = httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
		int code = res.statusCode();
		if (code / 100 != 2) {
			throw new IOException("Garmin callback HTTP " + code);
		}
		return res.body();
	}

	private static void assertTrustedGarminActivityCallbackUrl(String url) throws IOException {
		if (url == null || url.isBlank()) {
			throw new IOException("Garmin callback URL empty");
		}
		final URI uri;
		try {
			uri = URI.create(url.trim()).normalize();
		} catch (IllegalArgumentException e) {
			throw new IOException("Garmin callback URL invalid", e);
		}
		if (!isAllowedGarminPullUri(uri)) {
			throw new IOException("Garmin callback URL not allowed");
		}
	}

	// SSRF allowlist before outbound GET to callbackURL from ping JSON
	private static boolean isAllowedGarminPullUri(URI uri) {
		String host = uri.getHost();
		int port = uri.getPort();
		String path = uri.getPath();
		return "https".equalsIgnoreCase(uri.getScheme())
				&& uri.getUserInfo() == null
				&& uri.getFragment() == null
				&& host != null
				&& host.equalsIgnoreCase("apis.garmin.com")
				&& (port == -1 || port == 443)
				&& path != null
				&& path.startsWith("/wellness-api/");
	}

	private static String urlEncode(@Nullable String v) {
		return URLEncoder.encode(Objects.toString(v, ""), StandardCharsets.UTF_8);
	}

	/** Returns null if member is missing, null, not a string or blank */
	private static String jsonObjectMemberAsString(JsonObject o, String member) {
		JsonElement el = o.get(member);
		if (el == null || el.isJsonNull() || !el.isJsonPrimitive()) {
			return null;
		}
		JsonPrimitive p = el.getAsJsonPrimitive();
		if (!p.isString()) {
			return null;
		}
		String s = p.getAsString();
		return s.isBlank() ? null : s;
	}

	private JsonObject exchangeAuthorizationCode(String code, String codeVerifier, String redirectUriParam)
			throws IOException, InterruptedException {
		String form = "grant_type=authorization_code"
				+ "&client_id=" + urlEncode(clientId)
				+ "&client_secret=" + urlEncode(clientSecret)
				+ "&code=" + urlEncode(code)
				+ "&code_verifier=" + urlEncode(codeVerifier)
				+ "&redirect_uri=" + urlEncode(redirectUriParam);
		HttpRequest tokenReq = HttpRequest.newBuilder()
				.uri(URI.create(TOKEN_URL))
				.timeout(GARMIN_HTTP_TIMEOUT)
				.header("Content-Type", "application/x-www-form-urlencoded")
				.POST(HttpRequest.BodyPublishers.ofString(form))
				.build();
		HttpResponse<String> tokenRes = httpClient.send(tokenReq, HttpResponse.BodyHandlers.ofString());
		if (tokenRes.statusCode() / 100 != 2) {
			LOG.warn("Garmin token exchange failed: HTTP " + tokenRes.statusCode() + " " + tokenRes.body());
			return null;
		}
		return new JsonParser().parse(tokenRes.body()).getAsJsonObject();
	}

	private String fetchGarminUserId(String accessToken) throws IOException, InterruptedException {
		HttpRequest userReq = HttpRequest.newBuilder()
				.uri(URI.create(USER_ID_URL))
				.timeout(GARMIN_HTTP_TIMEOUT)
				.header("Authorization", "Bearer " + accessToken)
				.GET()
				.build();
		HttpResponse<String> userRes = httpClient.send(userReq, HttpResponse.BodyHandlers.ofString());
		if (userRes.statusCode() / 100 != 2) {
			LOG.warn("Garmin user id failed: HTTP " + userRes.statusCode() + " " + userRes.body());
			return null;
		}
		JsonObject userJson = new JsonParser().parse(userRes.body()).getAsJsonObject();
		return jsonObjectMemberAsString(userJson, JSON_USER_ID);
	}

	private void applyUserPermissionsFromGarmin(GarminUserConnectionRepository.GarminUserConnection row) {
		applyGarminPermissionFlags(row, Set.of());
		try {
			JsonArray permArray = fetchGarminPermissionsArray(row.accessToken);
			if (permArray == null) {
				return;
			}
			applyGarminPermissionFlags(row, permissionsToSet(permArray));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			LOG.warn("Garmin user permissions interrupted");
		} catch (Exception e) {
			LOG.warn("Garmin user permissions request failed", e);
		}
	}

	private JsonArray fetchGarminPermissionsArray(String accessToken) throws IOException, InterruptedException {
		for (int attempt = 0; attempt < 3; attempt++) {
			HttpRequest req = HttpRequest.newBuilder()
					.uri(URI.create(USER_PERMISSIONS_URL))
					.timeout(GARMIN_HTTP_TIMEOUT)
					.header("Authorization", "Bearer " + accessToken)
					.GET()
					.build();
			HttpResponse<String> res = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
			if (res.statusCode() / 100 == 2) {
				return extractPermissionsArray(res.body());
			}
			if (attempt < 2) {
				Thread.sleep(2000);
			} else {
				LOG.warn("Garmin user permissions failed: HTTP " + res.statusCode() + " " + res.body());
			}
		}
		return null;
	}

	private static Set<String> permissionsToSet(JsonArray permArray) {
		Set<String> granted = new HashSet<>();
		for (JsonElement e : permArray) {
			if (e.isJsonPrimitive() && e.getAsJsonPrimitive().isString()) {
				granted.add(e.getAsString());
			}
		}
		return granted;
	}

	private static void applyGarminPermissionFlags(GarminUserConnectionRepository.GarminUserConnection row, Set<String> granted) {
		row.historicalDataExport = granted.contains(PERM_HISTORICAL_DATA_EXPORT);
		row.activityExport = granted.contains(PERM_ACTIVITY_EXPORT);
	}

	private boolean applyTokenResponse(GarminUserConnectionRepository.GarminUserConnection row, JsonObject tokenJson) {
		String access = jsonObjectMemberAsString(tokenJson, JSON_ACCESS_TOKEN);
		if (access == null || access.isBlank()) {
			LOG.warn("Garmin token response: missing or blank access_token userid=" + row.userid);
			return false;
		}
		row.accessToken = access;
		String refresh = jsonObjectMemberAsString(tokenJson, JSON_REFRESH_TOKEN);
		if (refresh != null) {
			row.refreshToken = refresh;
		}
		int expiresIn = tokenJson.has(JSON_EXPIRES_IN) ? tokenJson.get(JSON_EXPIRES_IN).getAsInt() : 86400;
		// Garmin OAuth doc: subtract 600+ s from expires_in before refresh to cover network/clock skew.
		// Floor at 60 s so a short or odd expires_in never makes accessExpiresTime immediate/nonpositive effective TTL.
		row.accessExpiresTime = System.currentTimeMillis() + Math.max(60, expiresIn - 600) * 1000L;
		return true;
	}
}
