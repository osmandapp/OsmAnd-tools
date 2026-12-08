package net.osmand.search;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.zip.GZIPInputStream;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.NameTileIndexReader;
import net.osmand.binary.NameTileIndexWriter;
import net.osmand.obf.OBFDataCreator;

/** The sections are added to a map once, and the map stays the same if their writing was interrupted */
public class NameTileIndexWriterTest {

	private static final String SOURCE = "../../../resources/test-resources/spatial_search/src/spain_square.json.gz";
	private static final int CONFIRM = 3; // bytes of versionConfirm
	private static final int TAIL = 64;

	@Rule
	public TemporaryFolder folder = new TemporaryFolder();

	private File map;
	private File journal;
	private byte[] before;

	@Before
	public void createMap() throws Exception {
		map = new File(folder.getRoot(), "map.obf");
		journal = new File(folder.getRoot(), "map.obf.tileindex");
		File source = new File(folder.getRoot(), "map.json");
		try (InputStream in = new GZIPInputStream(new FileInputStream(SOURCE))) {
			Files.copy(in, source.toPath());
		}
		new OBFDataCreator().create(map.getAbsolutePath(), new String[] { source.getAbsolutePath() });
		before = Files.readAllBytes(map.toPath());
	}

	@Test
	public void addsSectionsOnce() throws IOException {
		map.setLastModified(1_000_000_000_000L);
		assertTrue(NameTileIndexWriter.isNeeded(map));
		assertTrue(NameTileIndexWriter.append(map));
		assertFalse(NameTileIndexWriter.isNeeded(map));
		assertFalse(journal.exists());
		assertEquals(1_000_000_000_000L, map.lastModified());
		byte[] after = Files.readAllBytes(map.toPath());
		assertArrayEquals(Arrays.copyOf(before, before.length - CONFIRM), Arrays.copyOf(after, before.length - CONFIRM));
		assertFalse(NameTileIndexWriter.append(map));
		assertArrayEquals(after, Files.readAllBytes(map.toPath()));
		try (RandomAccessFile raf = new RandomAccessFile(map, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(raf, map);
			assertEquals(reader.getAddressIndexes().size() + reader.getPoiIndexes().size(),
					NameTileIndexReader.read(reader).size());
		}
	}

	@Test
	public void restoresInterruptedMap() throws IOException {
		NameTileIndexWriter.append(map);
		byte[] after = Files.readAllBytes(map.toPath());
		int start = before.length - CONFIRM;
		for (int length : new int[] { start, start + 1, start + 10, (start + after.length) / 2, after.length - 1, after.length }) {
			Files.write(map.toPath(), Arrays.copyOf(after, length));
			writeJournal();
			assertTrue(NameTileIndexWriter.isNeeded(map));
			assertTrue(NameTileIndexWriter.append(map));
			assertFalse(journal.exists());
			assertArrayEquals("interrupted at " + length, after, Files.readAllBytes(map.toPath()));
		}
	}

	@Test
	public void keepsMapDownloadedAfterInterruption() throws IOException {
		writeJournal();
		NameTileIndexWriter.append(map);
		byte[] after = Files.readAllBytes(map.toPath());
		byte[] other = after.clone();
		other[before.length - CONFIRM - 1]++; // not the map of the journal
		Files.write(map.toPath(), other);
		writeJournal();
		assertFalse(NameTileIndexWriter.append(map));
		assertFalse(journal.exists());
		assertArrayEquals(other, Files.readAllBytes(map.toPath()));
	}

	private void writeJournal() throws IOException {
		ByteArrayOutputStream bytes = new ByteArrayOutputStream();
		DataOutputStream out = new DataOutputStream(bytes);
		out.writeLong(before.length);
		out.write(before, before.length - CONFIRM - TAIL, TAIL);
		Files.write(journal.toPath(), bytes.toByteArray());
	}
}
