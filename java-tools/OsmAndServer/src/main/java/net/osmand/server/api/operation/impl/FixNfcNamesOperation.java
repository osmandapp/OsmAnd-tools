package net.osmand.server.api.operation.impl;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.ZipException;

import jakarta.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import net.osmand.server.api.operation.AdminOperation;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;
import net.osmand.server.api.repo.CloudUserFilesRepository.UserFileNoData;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.services.NfcFileNameService;
import net.osmand.server.api.services.ShareFileService;
import net.osmand.server.api.services.StorageService;
import net.osmand.server.api.services.UserdataService;
import net.osmand.shared.util.KUnicode;
import net.osmand.util.Algorithms;

/** Renames Cloud file names to NFC. */
@Component
@AdminOperation(name = "fix-nfc-names")
public class FixNfcNamesOperation extends AbstractFileFixOperation {

	private static final Logger LOG = LoggerFactory.getLogger(FixNfcNamesOperation.class);

	private final ShareFileService shareFileService;
	private final NfcFileNameService nfcFileNameService;
	private final Map<Long, String> fileTags = new ConcurrentHashMap<>();

	private enum Rename {
		ONE_FORM(null), BOTH_FORMS("both forms"), KEPT("kept for review, deleted form has newer content");

		final String tag;

		Rename(String tag) {
			this.tag = tag;
		}
	}

	public FixNfcNamesOperation(CloudUsersRepository usersRepository, CloudUserFilesRepository filesRepository,
								UserdataService userdataService, StorageService storageService,
								ShareFileService shareFileService, NfcFileNameService nfcFileNameService) {
		super(usersRepository, filesRepository, userdataService, storageService);
		this.shareFileService = shareFileService;
		this.nfcFileNameService = nfcFileNameService;
	}

	@Override
	protected boolean accepts(String name) {
		return name != null && !NfcFileNameService.isNfc(name);
	}

	/** One entry per name, deleted names included. */
	@Override
	protected List<UserFileNoData> listFiles(int userId, Params params) {
		List<UserFileNoData> result = new ArrayList<>();
		Set<String> names = new HashSet<>();
		for (UserFileNoData file : userdataService.generateFiles(userId, null, true, false, typesOf(params)).allFiles) {
			if (names.add(UserdataService.getFileId(file))) {
				result.add(file);
			}
		}
		return result;
	}

	@Override
	protected boolean fix(UserFile file, Params params) throws IOException {
		String newName = KUnicode.INSTANCE.normalizeNFC(file.name);
		Rename rename;
		if (isTest(params)) {
			rename = getRename(getVersions(file, file.name), getVersions(file, newName));
		} else {
			Map<UserFile, byte[]> oldContent = new HashMap<>();
			try {
				rename = nfcFileNameService.inNameLock(file.userid, () -> renameToNfc(file, newName, oldContent));
			} catch (IOException | RuntimeException e) {
				restoreContent(oldContent);
				throw e;
			}
		}
		if (rename == Rename.KEPT) {
			LOG.warn("Kept both name forms for manual review: {}, userid={}, name={}", rename.tag, file.userid, file.name);
		}
		if (rename.tag != null) {
			fileTags.put(file.id, rename.tag);
		}
		return true;
	}

	/** Kept when the merge would bring deleted content back. */
	private Rename getRename(List<UserFile> versions, List<UserFile> nfcVersions) {
		if (nfcVersions.isEmpty()) {
			return Rename.ONE_FORM;
		}
		if (hasNewerDeletedContent(versions, nfcVersions) || hasNewerDeletedContent(nfcVersions, versions)) {
			return Rename.KEPT;
		}
		return Rename.BOTH_FORMS;
	}

	private static boolean hasNewerDeletedContent(List<UserFile> deletedForm, List<UserFile> liveForm) {
		if (deletedForm.isEmpty() || liveForm.isEmpty()
				|| UserdataService.hasContent(deletedForm.get(0)) || !UserdataService.hasContent(liveForm.get(0))) {
			return false;
		}
		Date liveTime = liveForm.get(0).updatetime;
		return deletedForm.stream().anyMatch(v -> UserdataService.hasContent(v) && v.updatetime.after(liveTime));
	}

	/** Writes the NFC track path into every .info version; old content goes to oldContent for rollback. */
	private void saveNfcInfoContent(List<UserFile> versions, Map<UserFile, byte[]> oldContent) throws IOException {
		for (int i = versions.size() - 1; i >= 0; i--) {
			UserFile v = versions.get(i);
			if (!UserdataService.hasContent(v)) {
				continue;
			}
			byte[] content = readInfoContent(v);
			byte[] nfcContent = content == null ? null : NfcFileNameService.getNfcInfoContent(content, v.userid, v.name);
			if (nfcContent != null) {
				oldContent.put(v, content);
				save(v, nfcContent);
			}
		}
	}

	/** Null for content over 1 MB, missing or broken: such a version is kept as is. */
	@Nullable
	private byte[] readInfoContent(UserFile v) throws IOException {
		if (v.filesize > NfcFileNameService.MAX_INFO_CONTENT_SIZE) {
			logKeptInfoContent(v, "over " + NfcFileNameService.MAX_INFO_CONTENT_SIZE + " bytes");
			return null;
		}
		byte[] content;
		try {
			content = readIfExists(v);
		} catch (ZipException | EOFException e) {
			logKeptInfoContent(v, e.getMessage());
			return null;
		}
		if (content == null) {
			logKeptInfoContent(v, "no content");
		}
		return content;
	}

	private void logKeptInfoContent(UserFile v, String reason) {
		LOG.warn("Keeping .info content as is: id={}, userid={}, name={}: {}", v.id, v.userid, v.name, reason);
	}

	/** Storage is outside the transaction, so a failed rename puts the old .info content back by hand. */
	private void restoreContent(Map<UserFile, byte[]> oldContent) {
		for (Map.Entry<UserFile, byte[]> entry : oldContent.entrySet()) {
			UserFile v = entry.getKey();
			try {
				save(v, entry.getValue());
			} catch (IOException | RuntimeException e) {
				LOG.warn("Failed to restore .info content: id={}, userid={}, name={}: {}", v.id, v.userid, v.name, e.getMessage());
			}
		}
	}

	/** Moves all versions, the share link and, once the track is NFC, the .info track path to NFC. */
	private Rename renameToNfc(UserFile file, String newName, Map<UserFile, byte[]> oldContent) throws IOException {
		String name = file.name;
		List<UserFile> versions = getVersions(file, name);
		List<UserFile> nfcVersions = getVersions(file, newName);
		Rename rename = getRename(versions, nfcVersions);
		if (rename == Rename.KEPT) {
			return rename;
		}
		boolean infoFile = name.endsWith(UserdataService.INFO_EXT);
		if (!infoFile) {
			saveNfcInfoContent(getVersions(file, newName + UserdataService.INFO_EXT), oldContent);
		} else if (!nfcFileNameService.trackKeepsNonNfcName(file.userid, name, file.type)) {
			saveNfcInfoContent(versions, oldContent);
		}
		Set<UserFile> staleDeletions = getStaleDeletions(versions, nfcVersions);
		filesRepository.deleteAll(staleDeletions);
		for (UserFile v : versions) {
			if (!staleDeletions.contains(v)) {
				renameKeepingStorageKey(v, newName);
			}
		}
		shareFileService.renameShareFile(name, newName, file.userid);
		return rename;
	}

	/** The storage key is built from the name, so the old key is saved before the rename. */
	private void renameKeepingStorageKey(UserFile v, String newName) {
		if (UserdataService.hasContent(v) && Algorithms.isEmpty(v.storagename)) {
			v.storagename = userdataService.storageFileName(v);
		}
		v.name = newName;
		filesRepository.save(v);
	}

	private List<UserFile> getVersions(UserFile file, String name) {
		return filesRepository.findAllByUseridAndNameAndTypeOrderByUpdatetimeDesc(file.userid, name, file.type);
	}

	/** With both forms: deletion markers newer than the newest live version, unless both forms are deleted. */
	private Set<UserFile> getStaleDeletions(List<UserFile> versions, List<UserFile> nfcVersions) {
		if (versions.isEmpty() || nfcVersions.isEmpty()) {
			return Set.of();
		}
		boolean deletedInBothForms = !UserdataService.hasContent(versions.get(0))
				&& !UserdataService.hasContent(nfcVersions.get(0));
		if (deletedInBothForms) {
			return Set.of();
		}
		List<UserFile> allVersions = new ArrayList<>(versions);
		allVersions.addAll(nfcVersions);
		allVersions.sort(Comparator.comparing((UserFile v) -> v.updatetime).reversed());
		Set<UserFile> staleDeletions = new HashSet<>();
		for (UserFile v : allVersions) {
			if (UserdataService.hasContent(v)) {
				break;
			}
			staleDeletions.add(v);
		}
		return staleDeletions;
	}

	@Override
	protected String tag(UserFile file) {
		String tag = fileTags.remove(file.id);
		return tag != null ? file.type + " " + tag : file.type;
	}
}
