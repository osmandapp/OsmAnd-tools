package net.osmand.server.api.services;

import com.amazonaws.services.s3.model.AmazonS3Exception;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.Nullable;
import jakarta.servlet.http.HttpSession;
import jakarta.transaction.Transactional;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserFilesRepository;
import net.osmand.server.api.repo.ShareFileRepository;
import net.osmand.server.controllers.pub.UserSessionResources;
import net.osmand.server.utils.exception.OsmAndPublicApiException;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import net.osmand.shared.io.KFile;
import okio.Buffer;
import okio.Source;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.zip.GZIPInputStream;

import static net.osmand.server.api.services.UserdataService.EMPTY_FILE_NAME;
import static net.osmand.server.api.services.UserdataService.FILE_TYPE_GPX;
import static net.osmand.server.api.services.UserdataService.isNonDeletedCloudFile;
import static net.osmand.server.api.services.WebUserdataService.INFO_FILE_EXT;
import static net.osmand.server.api.services.WebUserdataService.INFO_FILE_SUFFIX;

@Service
public class RenameFileService {

	private static final Log LOG = LogFactory.getLog(RenameFileService.class);

	private static final String RENAME_FILE_ERROR = "Error rename file!";
	private static final String DUPLICATE_FILE_ERROR = "Error create duplicate file!";
	private static final String RENAME_INFO_ERROR = "Error rename info file!";
	private static final String FILE_EXISTS_ERROR = "File with this name already exists!";
	private static final String FOLDER_EXISTS_ERROR = "Folder with this name already exists!";

	@Autowired
	CloudUserFilesRepository userFilesRepository;

	@Autowired
	UserdataService userdataService;

	@Autowired
	UserSessionResources sessionResources;

	@Autowired
	ShareFileService shareFileService;

	@Transactional(rollbackOn = IOException.class)
	public ResponseEntity<String> renameFolder(String folderName, String newFolderName, String type,
	                                           CloudUserDevicesRepository.CloudUserDevice dev, HttpSession session) throws IOException {
		if (userFilesRepository.findLatestFilesByFolderName(dev.userid, newFolderName + "/", type).stream()
				.anyMatch(file -> isNonDeletedCloudFile(file) && !file.name.endsWith(INFO_FILE_SUFFIX))) {
			return ResponseEntity.badRequest().body(FOLDER_EXISTS_ERROR);
		}
		Iterable<CloudUserFilesRepository.UserFile> files = userFilesRepository.findLatestFilesByFolderName(dev.userid, folderName + "/", type);
		List<CloudUserFilesRepository.UserFile> tracks = new ArrayList<>();
		Map<String, CloudUserFilesRepository.UserFile> infoFiles = new HashMap<>();
		for (CloudUserFilesRepository.UserFile file : files) {
			if (!isNonDeletedCloudFile(file)) {
				continue;
			}
			if (file.name.endsWith(INFO_FILE_SUFFIX)) {
				infoFiles.put(file.name, file);
			} else {
				tracks.add(file);
			}
		}
		if (tracks.isEmpty()) {
			return userdataService.ok();
		}
		long largestFileSize = tracks.stream().mapToLong(RenameFileService::zipSize).max().orElse(0);
		Optional<ResponseEntity<String>> quotaError = checkQuota(dev, type, largestFileSize);
		if (quotaError.isPresent()) {
			return quotaError.get();
		}
		List<PreparedRename> renames = new ArrayList<>();
		for (CloudUserFilesRepository.UserFile file : tracks) {
			String newName = newFolderName + file.name.substring(folderName.length());
			Optional<PreparedRename> rename = prepareRename(file, newName, infoFiles.get(file.name + INFO_FILE_EXT));
			if (rename.isEmpty()) {
				return ResponseEntity.badRequest().body(RENAME_INFO_ERROR);
			}
			renames.add(rename.get());
		}
		List<String> paths = renames.stream()
				.flatMap(rename -> sharePaths(rename.file().name, rename.newName()).stream())
				.toList();
		Map<String, ShareFileRepository.ShareFile> shareFiles = shareFileService.getShareFilesByPaths(dev.userid, type, paths);
		for (PreparedRename rename : renames) {
			applyRename(rename, type, dev, false, shareFiles, session);
		}

		return userdataService.ok();
	}

	@Transactional(rollbackOn = IOException.class)
	public ResponseEntity<String> renameFile(String oldName, String newName, String type, CloudUserDevicesRepository.CloudUserDevice dev,
	                                         boolean saveCopy, HttpSession session) throws IOException {
		CloudUserFilesRepository.UserFile file = userdataService.getLastFileVersion(dev.userid, oldName, type);
		if (!isNonDeletedCloudFile(file)) {
			return ResponseEntity.badRequest().body(saveCopy ? DUPLICATE_FILE_ERROR : RENAME_FILE_ERROR);
		}
		if (isNonDeletedCloudFile(userdataService.getLastFileVersion(dev.userid, newName, type))) {
			return ResponseEntity.badRequest().body(FILE_EXISTS_ERROR);
		}
		Optional<ResponseEntity<String>> quotaError = checkQuota(dev, type, zipSize(file));
		if (quotaError.isPresent()) {
			return quotaError.get();
		}
		CloudUserFilesRepository.UserFile infoFile = userdataService.getLastFileVersion(dev.userid, oldName + INFO_FILE_EXT, FILE_TYPE_GPX);
		Optional<PreparedRename> rename = prepareRename(file, newName, isNonDeletedCloudFile(infoFile) ? infoFile : null);
		if (rename.isEmpty()) {
			return ResponseEntity.badRequest().body(RENAME_INFO_ERROR);
		}
		Map<String, ShareFileRepository.ShareFile> shareFiles = saveCopy ? Map.of()
				: shareFileService.getShareFilesByPaths(dev.userid, type, sharePaths(oldName, newName));

		return applyRename(rename.get(), type, dev, saveCopy, shareFiles, session);
	}

	private Optional<ResponseEntity<String>> checkQuota(CloudUserDevicesRepository.CloudUserDevice dev, String type, long size) {
		try {
			userdataService.validateUserForUpload(dev, type, size);

			return Optional.empty();
		} catch (OsmAndPublicApiException e) {
			return Optional.of(ResponseEntity.badRequest().body(e.getMessage()));
		}
	}

	private static List<String> sharePaths(String oldName, String newName) {
		return List.of(oldName, newName, oldName + INFO_FILE_EXT, newName + INFO_FILE_EXT);
	}

	private static long zipSize(CloudUserFilesRepository.UserFile file) {
		return file.zipfilesize != null ? file.zipfilesize : 0;
	}

	private ResponseEntity<String> applyRename(PreparedRename rename, String type, CloudUserDevicesRepository.CloudUserDevice dev,
	                                           boolean saveCopy, Map<String, ShareFileRepository.ShareFile> shareFiles,
	                                           HttpSession session) throws IOException {
		CloudUserFilesRepository.UserFile file = rename.file();
		String oldName = file.name;
		String newName = rename.newName();
		File updatedFile = isFolderOnlyRename(oldName, newName) ? null : renameGpxTrack(file, newName);
		ResponseEntity<String> res;
		if (updatedFile != null) {
			sessionResources.addGpxTempFilesToSession(session, updatedFile);
			try (StorageService.InternalZipFile zipFile = StorageService.InternalZipFile.buildFromFileAndDelete(updatedFile)) {
				res = userdataService.uploadFile(zipFile, dev, newName, type, System.currentTimeMillis());
			}
		} else {
			res = userdataService.saveFileAs(file, dev, newName, saveCopy);
		}
		if (rename.renamedInfo() != null) {
			uploadRenamedInfoFile(rename.renamedInfo(), newName, dev);
		}
		if (!saveCopy) {
			if (rename.renamedInfo() != null) {
				userdataService.deleteRenamedFile(oldName + INFO_FILE_EXT, newName + INFO_FILE_EXT, FILE_TYPE_GPX, dev, shareFiles);
			} else if (rename.hasInfo()) {
				userdataService.deleteFile(oldName + INFO_FILE_EXT, FILE_TYPE_GPX, null, null, dev);
			}
			//delete file with old name
			userdataService.deleteRenamedFile(oldName, newName, type, dev, shareFiles);
		}

		return res;
	}

	// hasInfo without renamedInfo: the .info is broken and gets dropped
	private record PreparedRename(CloudUserFilesRepository.UserFile file, String newName, boolean hasInfo,
	                              @Nullable byte[] renamedInfo) {
	}

	// empty when the .info cannot be read from storage
	private Optional<PreparedRename> prepareRename(CloudUserFilesRepository.UserFile file, String newName,
	                                               @Nullable CloudUserFilesRepository.UserFile infoFile) {
		if (infoFile == null) {
			return Optional.of(new PreparedRename(file, newName, false, null));
		}
		byte[] stored = readStoredFile(infoFile);
		if (stored == null) {
			return Optional.empty();
		}

		return Optional.of(new PreparedRename(file, newName, true, renameInfoContent(infoFile, stored, newName)));
	}

	private static boolean isFolderOnlyRename(String oldName, String newName) {
		return oldName.substring(oldName.lastIndexOf('/') + 1).equals(newName.substring(newName.lastIndexOf('/') + 1));
	}

	private String prepareFileName(String fileName) {
		if (fileName == null || fileName.isEmpty()) {
			return null;
		}
		int lastDot = fileName.lastIndexOf('.');
		String name = lastDot > 0 ? fileName.substring(0, lastDot) : fileName;

		return name.substring(name.lastIndexOf('/') + 1);
	}

	private File renameGpxTrack(CloudUserFilesRepository.UserFile file, String newName) throws IOException {
		String preparedName = prepareFileName(newName);
		if (preparedName == null) {
			return null;
		}
		boolean isTrack = file.type.equals(FILE_TYPE_GPX) && !file.name.endsWith(EMPTY_FILE_NAME);
		if (isTrack) {
			GpxFile gpxFile = null;
			byte[] stored = readStoredFile(file);
			if (stored != null) {
				try (GZIPInputStream gzipIn = new GZIPInputStream(new ByteArrayInputStream(stored));
				     Source source = new Buffer().readFrom(gzipIn)) {
					gpxFile = GpxUtilities.INSTANCE.loadGpxFile(source);
				} catch (IOException e) {
					String loadError = String.format(
							"renameFile error: load-gpx-error %s id=%d userid=%d error (%s)",
							file.name, file.id, file.userid, e.getMessage());
					LOG.error(loadError);
				}
				if (gpxFile != null && gpxFile.getError() != null) {
					String corruptedError = String.format(
							"renameFile error: corrupted-gpx-file %s id=%d userid=%d error (%s)",
							file.name, file.id, file.userid, gpxFile.getError().getMessage());
					LOG.error(corruptedError);
				}
			}
			if (gpxFile != null && gpxFile.getError() == null && gpxFile.isOsmAndOrigin()
					&& !preparedName.equals(gpxFile.getMetadata().getName())) {
				gpxFile.updateTrackName(preparedName);
				File tmpGpx = File.createTempFile(UserdataService.tmpFilePrefix(preparedName), ".gpx");
				Exception exception = GpxUtilities.INSTANCE.writeGpxFile(new KFile(tmpGpx.getAbsolutePath()), gpxFile);
				if (exception != null) {
					String isError = String.format(
							"renameFile error: write-gpx-error %s id=%d userid=%d error (%s)",
							file.name, file.id, file.userid, exception.getMessage());
					LOG.error(isError);
				} else  {
					return tmpGpx;
				}
			}
		}

		return null;
	}

	// a file whose stored content is gone reads as empty, so a lost .info is dropped like a broken one
	@Nullable
	private byte[] readStoredFile(CloudUserFilesRepository.UserFile file) {
		if (file.data != null) {
			return file.data;
		}
		if (StorageService.LOCAL_STORAGE.equals(file.storage)) {
			LOG.warn(String.format("readStoredFile: no local data %s id=%d userid=%d", file.name, file.id, file.userid));

			return new byte[0];
		}
		try (InputStream in = userdataService.getInputStream(file)) {
			if (in == null) {
				LOG.error(String.format("readStoredFile error: no-input-stream %s id=%d userid=%d", file.name, file.id, file.userid));

				return null;
			}

			return in.readAllBytes();
		} catch (IOException | RuntimeException e) {
			if (e instanceof AmazonS3Exception s3Exception && "NoSuchKey".equals(s3Exception.getErrorCode())) {
				LOG.warn(String.format("readStoredFile: missing object %s id=%d userid=%d", file.name, file.id, file.userid));

				return new byte[0];
			}
			LOG.error(String.format("readStoredFile error: input-stream-error %s id=%d userid=%d error (%s)",
					file.name, file.id, file.userid, e.getMessage()));

			return null;
		}
	}

	@Nullable
	private byte[] renameInfoContent(CloudUserFilesRepository.UserFile file, byte[] stored, String newName) {
		try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(stored))) {
			// read json
			ObjectMapper mapper = new ObjectMapper();

			if (!(mapper.readTree(gis) instanceof ObjectNode json)) {
				LOG.warn(String.format("renameInfoContent: not a json object %s id=%d userid=%d", file.name, file.id, file.userid));

				return null;
			}
			String oldPath = json.path("file").asText();
			// save /tracks folder
			int tracksFolderEndIndex = oldPath.indexOf('/', oldPath.startsWith("/") ? 1 : 0);
			String folder = (tracksFolderEndIndex >= 0)
					? oldPath.substring(0, tracksFolderEndIndex + 1)
					: "";

			// save new name
			json.put("file", folder + newName);
			// prepare new json
			String jsonStr = mapper.writeValueAsString(json)
					.replace("/", "\\/");

			return jsonStr.getBytes(StandardCharsets.UTF_8);
		} catch (IOException e) {
			LOG.warn(String.format("renameInfoContent: broken info %s id=%d userid=%d error (%s)",
					file.name, file.id, file.userid, e.getMessage()));

			return null;
		}
	}

	private void uploadRenamedInfoFile(byte[] renamedInfo, String newName, CloudUserDevicesRepository.CloudUserDevice dev) throws IOException {
		try (StorageService.InternalZipFile zipFile = StorageService.InternalZipFile.buildFromBytes(renamedInfo)) {
			userdataService.uploadFile(zipFile, dev, newName + INFO_FILE_EXT, FILE_TYPE_GPX, System.currentTimeMillis());
		}
	}
}
