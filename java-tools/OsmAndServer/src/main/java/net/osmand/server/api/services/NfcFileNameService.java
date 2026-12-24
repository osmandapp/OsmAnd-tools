package net.osmand.server.api.services;

import static net.osmand.server.api.services.UserdataService.BRAND_DEVICE_APPLE;
import static net.osmand.server.api.services.UserdataService.FILE_TYPE_FAVOURITES;
import static net.osmand.server.api.services.UserdataService.INFO_EXT;
import static net.osmand.server.api.services.UserdataService.INFO_FILE_FIELD;

import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.zip.GZIPInputStream;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import jakarta.annotation.Nullable;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.controllers.pub.UserdataController.UserFilesResults;
import net.osmand.server.api.services.StorageService.InternalZipFile;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import net.osmand.shared.util.KUnicode;
import okio.Buffer;
import okio.Source;

/** New Cloud names from iOS in NFC, as Foundation writes file names there in NFD. A name already in the Cloud keeps its form. */
@Service
public class NfcFileNameService {

	private static final Log LOG = LogFactory.getLog(NfcFileNameService.class);

	private static final int MAX_INFO_CONTENT_SIZE = (int) UserdataService.MB;
	private static final ObjectMapper INFO_MAPPER = new ObjectMapper();

	@Autowired
	private CloudUserFilesRepository filesRepository;

	@Autowired
	private GpxService gpxService;

	/** The name and content an upload is stored under, the content is a new one when it was rewritten in NFC. */
	public record StoredUpload(String name, InternalZipFile content) {
	}

	/** nfcContent: the .info track path or the favorites group name goes in NFC too. */
	private record UploadName(String name, boolean nfcContent) {
	}

	public StoredUpload getStoredUpload(CloudUserDevice dev, String name, String type, InternalZipFile zipfile)
			throws IOException {
		if (isNfc(name) || !BRAND_DEVICE_APPLE.equals(dev.brand)) {
			return new StoredUpload(name, zipfile);
		}
		UploadName uploadName = getUploadName(dev.userid, name, type);
		if (!uploadName.nfcContent()) {
			return new StoredUpload(uploadName.name(), zipfile);
		}
		InternalZipFile content = name.endsWith(INFO_EXT)
				? getNfcInfoZipFile(zipfile, uploadName.name(), dev.userid)
				: getNfcFavoritesZipFile(zipfile, uploadName.name(), dev.userid);

		return new StoredUpload(uploadName.name(), content);
	}

	/** Both name forms are one file on phones, so a deleted copy shows its last version while the other copy is live. */
	public void hideDeletionsOfLiveNames(UserFilesResults result) {
		if (result.allFiles == null) {
			return;
		}
		Set<String> seenKeys = new HashSet<>();
		Set<String> liveNfcKeys = new HashSet<>();
		for (UserFileNoData file : result.allFiles) {
			String key = getFileKey(file);
			if (seenKeys.add(key) && file.filesize >= 0) {
				liveNfcKeys.add(KUnicode.INSTANCE.normalizeNFC(key));
			}
		}
		Set<String> keysWithLiveVersion = new HashSet<>();
		for (Iterator<UserFileNoData> iterator = result.allFiles.iterator(); iterator.hasNext(); ) {
			UserFileNoData file = iterator.next();
			String key = getFileKey(file);
			if (file.filesize >= 0) {
				keysWithLiveVersion.add(key);
			} else if (!keysWithLiveVersion.contains(key) && liveNfcKeys.contains(KUnicode.INSTANCE.normalizeNFC(key))) {
				iterator.remove();
			}
		}
	}

	private UploadName getUploadName(int userid, String name, String type) {
		String storedName = getStoredName(userid, name, type);
		if (storedName.equals(name)) {
			return new UploadName(name, false);
		}
		if (name.endsWith(INFO_EXT)) {
			return getNewInfoUploadName(userid, name, storedName, type);
		}
		// Rare: iOS keeps favorite group names as given, so an NFD group comes from an imported file
		boolean favorites = FILE_TYPE_FAVOURITES.equals(type);

		return new UploadName(storedName, favorites);
	}

	/** NFC name, or the exact non-NFC name while rows with it exist. */
	private String getStoredName(int userid, String name, String type) {
		String nfcName = KUnicode.INSTANCE.normalizeNFC(name);
		if (nfcName.equals(name) || !filesRepository.existsByUseridAndNameAndType(userid, name, type)) {
			return nfcName;
		}

		return name;
	}

	/** A new non-NFC .info follows the form of its track, unless an NFC .info already exists. */
	private UploadName getNewInfoUploadName(int userid, String name, String nfcName, String type) {
		String trackName = UserdataService.removeInfoExt(name);
		if (!getStoredName(userid, trackName, type).equals(trackName)) {
			return new UploadName(nfcName, true);
		}
		boolean nfcInfoExists = filesRepository.existsByUseridAndNameAndType(userid, nfcName, type);

		return new UploadName(nfcInfoExists ? nfcName : name, false);
	}

	/** Content over 1 MB or not JSON is kept as is. */
	private InternalZipFile getNfcInfoZipFile(InternalZipFile zipfile, String name, int userid) throws IOException {
		byte[] content;
		try (InputStream in = new GZIPInputStream(zipfile.getInputStream())) {
			content = in.readNBytes(MAX_INFO_CONTENT_SIZE + 1);
		}
		if (content.length > MAX_INFO_CONTENT_SIZE) {
			LOG.warn(String.format("Kept .info JSON over %d bytes as is for user %d, file %s", MAX_INFO_CONTENT_SIZE, userid, name));

			return zipfile;
		}
		byte[] nfcContent = getNfcInfoContent(content, userid, name);

		return nfcContent == null ? zipfile : InternalZipFile.buildFromBytes(nfcContent);
	}

	/** .info JSON with the track path in NFC, null if the path is already NFC or the JSON is broken. */
	@Nullable
	private static byte[] getNfcInfoContent(byte[] content, int userid, String name) {
		try {
			JsonNode json = INFO_MAPPER.readTree(content);
			String path = json.path(INFO_FILE_FIELD).textValue();
			String nfcPath = path == null ? null : KUnicode.INSTANCE.normalizeNFC(path);
			if (nfcPath == null || nfcPath.equals(path)) {
				return null;
			}
			((ObjectNode) json).put(INFO_FILE_FIELD, nfcPath);

			return UserdataService.writeInfoJson(json);
		} catch (IOException e) {
			LOG.warn(String.format("Kept .info JSON as is for user %d, file %s: %s", userid, name, e.getMessage()));

			return null;
		}
	}

	/** Favorites with the group names in NFC, a file that is not GPX is kept as is. */
	private InternalZipFile getNfcFavoritesZipFile(InternalZipFile zipfile, String name, int userid) throws IOException {
		GpxFile gpxFile;
		try (InputStream in = new GZIPInputStream(zipfile.getInputStream()); Source source = new Buffer().readFrom(in)) {
			gpxFile = GpxUtilities.INSTANCE.loadGpxFile(source);
		}
		if (gpxFile.getError() != null) {
			LOG.warn(String.format("Kept favorites as is for user %d, file %s: %s", userid, name, gpxFile.getError().getMessage()));

			return zipfile;
		}
		if (!gpxFile.setNfcGroupNames()) {
			return zipfile;
		}

		return InternalZipFile.buildFromFileAndDelete(gpxService.createTmpFileByGpxFile(gpxFile, name));
	}

	private static String getFileKey(UserFileNoData file) {
		return file.type + "____" + file.name;
	}

	private static boolean isNfc(String name) {
		return KUnicode.INSTANCE.normalizeNFC(name).equals(name);
	}
}
