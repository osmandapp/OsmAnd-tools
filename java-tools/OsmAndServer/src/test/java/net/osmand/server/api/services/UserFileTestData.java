package net.osmand.server.api.services;

import static net.osmand.server.api.services.UserdataService.FILE_TYPE_GPX;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPOutputStream;

import net.osmand.server.api.repo.CloudUserFilesRepository.UserFile;

final class UserFileTestData {

	private UserFileTestData() {
	}

	static UserFile file(String name) {
		UserFile file = new UserFile();
		file.userid = 1;
		file.type = FILE_TYPE_GPX;
		file.name = name;
		file.filesize = 100L;
		file.zipfilesize = 50L;

		return file;
	}

	static byte[] gzip(String text) throws IOException {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		try (GZIPOutputStream gz = new GZIPOutputStream(out)) {
			gz.write(text.getBytes(StandardCharsets.UTF_8));
		}

		return out.toByteArray();
	}
}
