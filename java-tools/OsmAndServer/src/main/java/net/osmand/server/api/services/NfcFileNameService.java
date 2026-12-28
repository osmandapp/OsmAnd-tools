package net.osmand.server.api.services;

import static net.osmand.server.api.services.UserdataService.BRAND_DEVICE_APPLE;
import static net.osmand.server.api.services.UserdataService.BRAND_DEVICE_WEB;
import static net.osmand.server.api.services.UserdataService.INFO_EXT;
import static net.osmand.server.api.services.UserdataService.INFO_FILE_FIELD;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.GZIPInputStream;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import jakarta.annotation.Nullable;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.services.StorageService.InternalZipFile;
import net.osmand.shared.util.KUnicode;

/** Cloud file names in NFC. A non-NFC name is kept only while the user still has rows with it. */
@Service
public class NfcFileNameService {

	private static final Log LOG = LogFactory.getLog(NfcFileNameService.class);

	public static final int MAX_INFO_CONTENT_SIZE = 1024 * 1024;
	private static final ObjectMapper INFO_MAPPER = new ObjectMapper();

	@Autowired
	private CloudUserFilesRepository filesRepository;

	@Autowired
	private PlatformTransactionManager transactionManager;

	/** Code that runs under the user name lock. */
	public interface NameLockedAction<T> {
		T run() throws IOException;
	}

	/** Stores an upload under the chosen name and content. */
	public interface UploadWriter<T> {
		T write(String name, InternalZipFile content) throws IOException;
	}

	/** nfcInfoPath: rewrite the track path inside the .info to NFC. */
	private record UploadName(String name, boolean nfcInfoPath) {
	}

	// Requests: upload, download, delete, rename

	/** NFC name, or the exact non-NFC name while rows with it exist. */
	public String getStoredName(int userid, String name, String type) {
		String nfcName = KUnicode.INSTANCE.normalizeNFC(name);
		if (nfcName.equals(name) || !filesRepository.existsByUseridAndNameAndType(userid, name, type)) {
			return nfcName;
		}
		return name;
	}

	/** Until its track is renamed, a non-NFC .info keeps the non-NFC track path. */
	public boolean trackKeepsNonNfcName(int userid, String infoName, String type) {
		String trackName = UserdataService.removeInfoExt(infoName);
		return getStoredName(userid, trackName, type).equals(trackName);
	}

	/** A non-NFC name is resolved and stored under the lock, so a parallel rename cannot add a second form. */
	public <T> T upload(CloudUserDevice dev, boolean normalizeName, String name, String type, InternalZipFile zipfile,
			UploadWriter<T> writer) throws IOException {
		if (isNfc(name) || !storesNfcName(dev, normalizeName)) {
			return writer.write(name, zipfile);
		}
		int userid = dev.userid;
		return inNameLock(userid, () -> {
			UploadName uploadName = getUploadName(userid, name, type);
			InternalZipFile content = uploadName.nfcInfoPath() ? getNfcInfoZipFile(zipfile, uploadName.name(), userid) : zipfile;
			return writer.write(uploadName.name(), content);
		});
	}

	/** Stored name plus every other not deleted form; only the sent name for old Android, which sees the forms as different files. */
	public List<String> getNamesToDelete(CloudUserDevice dev, boolean normalizeName, String name, String type) {
		if (!storesNfcName(dev, normalizeName)) {
			return List.of(name);
		}
		return getNamesToDelete(dev.userid, name, getStoredName(dev.userid, name, type), type);
	}

	/** Another not deleted form of the name old Android deletes: it sees the forms as different files. */
	@Nullable
	public String getLiveFormToMergeInto(CloudUserDevice dev, boolean normalizeName, String name, String type) {
		if (storesNfcName(dev, normalizeName) || !isLiveFile(dev.userid, name, type)) {
			return null;
		}
		for (String form : getForms(name)) {
			if (!form.equals(name) && isLiveFile(dev.userid, form, type)) {
				return form;
			}
		}
		return null;
	}

	/** Nothing if both names lead to one file; only the old form if they differ in form only. */
	public List<String> getNamesToDeleteOnRename(int userid, String oldName, String newName, String type) {
		String storedName = getStoredName(userid, oldName, type);
		if (storedName.equals(getStoredName(userid, newName, type))) {
			return List.of();
		}
		if (KUnicode.INSTANCE.normalizeNFC(oldName).equals(KUnicode.INSTANCE.normalizeNFC(newName))) {
			return List.of(storedName);
		}
		return getNamesToDelete(userid, oldName, storedName, type);
	}

	/** Per-user lock until the transaction ends, only for a name with two forms: only such names race with fix-nfc-names. */
	public void lockNames(int userid, String name) {
		if (hasTwoForms(name)) {
			filesRepository.lockFileNames(userid);
		}
	}

	/** The newest live version among the name forms, else the stored name's last version, which callers skip as deleted. */
	public UserFile getNewestLiveVersion(int userid, String name, String type) {
		String storedName = getStoredName(userid, name, type);
		UserFile newest = filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(userid, storedName, type);
		for (String form : getForms(name)) {
			if (form.equals(storedName)) {
				continue;
			}
			UserFile last = filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(userid, form, type);
			if (isNewerLiveVersion(last, newest)) {
				newest = last;
			}
		}
		return newest;
	}

	/** Until the Android fix is released: old Android matches Cloud names with local ones as is, so only the fixed apps send normalizeName. */
	private static boolean storesNfcName(CloudUserDevice dev, boolean normalizeName) {
		return normalizeName || BRAND_DEVICE_WEB.equals(dev.brand) || BRAND_DEVICE_APPLE.equals(dev.brand);
	}

	private UploadName getUploadName(int userid, String name, String type) {
		String storedName = getStoredName(userid, name, type);
		if (storedName.equals(name) || !name.endsWith(INFO_EXT)) {
			return new UploadName(storedName, false);
		}
		return getNewInfoUploadName(userid, name, storedName, type);
	}

	/** A new non-NFC .info follows the form of its track, unless an NFC .info already exists. */
	private UploadName getNewInfoUploadName(int userid, String name, String nfcName, String type) {
		if (!trackKeepsNonNfcName(userid, name, type)) {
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

	private List<String> getNamesToDelete(int userid, String name, String storedName, String type) {
		List<String> names = new ArrayList<>();
		names.add(storedName);
		for (String form : getForms(name)) {
			if (!form.equals(storedName) && isLiveFile(userid, form, type)) {
				names.add(form);
			}
		}
		return names;
	}

	private boolean isLiveFile(int userid, String name, String type) {
		UserFile last = filesRepository.findTopByUseridAndNameAndTypeOrderByUpdatetimeDesc(userid, name, type);
		return last != null && UserdataService.hasContent(last);
	}

	private static boolean isNewerLiveVersion(UserFile version, UserFile current) {
		if (version == null || !UserdataService.hasContent(version)) {
			return false;
		}
		return current == null || !UserdataService.hasContent(current) || version.updatetime.after(current.updatetime);
	}

	private static Set<String> getForms(String name) {
		return new LinkedHashSet<>(List.of(KUnicode.INSTANCE.normalizeNFC(name), KUnicode.INSTANCE.normalizeNFD(name)));
	}

	private static boolean hasTwoForms(String name) {
		return getForms(name).size() > 1;
	}

	// Also used by fix-nfc-names

	public static boolean isNfc(String name) {
		return KUnicode.INSTANCE.normalizeNFC(name).equals(name);
	}

	/** Runs the action in a transaction that holds the user lock. */
	public <T> T inNameLock(int userid, NameLockedAction<T> action) throws IOException {
		try {
			return new TransactionTemplate(transactionManager).execute(status -> {
				filesRepository.lockFileNames(userid);
				try {
					return action.run();
				} catch (IOException e) {
					throw new UncheckedIOException(e);
				}
			});
		} catch (UncheckedIOException e) {
			throw e.getCause();
		}
	}

	/** .info JSON with the track path in NFC; null if the path is already NFC or the JSON is broken. */
	@Nullable
	public static byte[] getNfcInfoContent(byte[] content, int userid, String name) {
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
}
