package net.osmand.obf;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

import com.google.protobuf.CodedOutputStream;

import gnu.trove.map.hash.TLongObjectHashMap;
import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.MapIndex;
import net.osmand.binary.BinaryMapIndexReader.MapRoot;
import net.osmand.binary.BinaryMapIndexReader.SearchRequest;
import net.osmand.obf.diff.ObfFileInMemory;
import net.osmand.obf.preparation.MapPolygonMerger;
import rtree.RTreeException;

public class ObfPolygonMerger {

	public static final String HELP = "<input.obf> <output.obf> [--types=landuse=forest,natural=wood] [--tolerance=0.5]: merges neighbouring"
			+ " forests, fields, lakes of the map levels z9 - z14 into bigger polygons, tolerance is the max shift of a"
			+ " border in pixels";
	private static final int MIN_ZOOM = 9;
	private static final int MAX_ZOOM = 14;
	private static final int SIZE_BYTES = 4;

	private record Level(MapRoot root, File file, MapRoot newRoot) {
	}

	public static void main(String[] args) throws IOException {
		Set<String> types = MapPolygonMerger.DEFAULT_TYPES;
		double tolerance = MapPolygonMerger.DEFAULT_TOLERANCE;
		List<String> files = new ArrayList<>();
		for (String arg : args) {
			if (arg.startsWith("--types=")) {
				types = Set.of(arg.substring("--types=".length()).split(","));
			} else if (arg.startsWith("--tolerance=")) {
				tolerance = Double.parseDouble(arg.substring("--tolerance=".length()));
			} else {
				files.add(arg);
			}
		}
		if (files.size() != 2) {
			System.out.println("Usage: merge-obf-polygons " + HELP);
			return;
		}
		new ObfPolygonMerger().merge(new File(files.get(0)), new File(files.get(1)), types, tolerance);
	}

	public void mergeInPlace(File file, double tolerance) throws IOException {
		File merged = new File(file.getParentFile(), file.getName() + ".merged");
		merge(file, merged, MapPolygonMerger.DEFAULT_TYPES, tolerance);
		Files.move(merged.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING);
	}

	public void merge(File input, File output, Set<String> types, double tolerance) throws IOException {
		if (input.getCanonicalFile().equals(output.getCanonicalFile())) {
			throw new IllegalArgumentException("Output file is equal to the input file " + input);
		}
		List<Level> levels = new ArrayList<>();
		try (RandomAccessFile raf = new RandomAccessFile(input, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(raf, input);
			for (MapIndex mapIndex : reader.getMapIndexes()) {
				if (!mapIndex.isBaseMap()) {
					levels.addAll(mergeLevels(reader, mapIndex, types, tolerance, output));
				}
			}
			write(raf, reader.getMapIndexes(), levels, output);
		} finally {
			for (Level level : levels) {
				level.file.delete();
			}
		}
		output.setLastModified(input.lastModified());
	}

	private List<Level> mergeLevels(BinaryMapIndexReader reader, MapIndex mapIndex, Set<String> types, double tolerance, File output)
			throws IOException {
		MapPolygonMerger merger = new MapPolygonMerger(mapIndex, types, tolerance);
		List<MapRoot> roots = new ArrayList<>(mapIndex.getRoots());
		roots.sort(Comparator.comparingInt(MapRoot::getMaxZoom).reversed());
		Collection<BinaryMapDataObject> detailed = null;
		List<Level> levels = new ArrayList<>();
		for (MapRoot root : roots) {
			if (root.getMaxZoom() > MAX_ZOOM) {
				detailed = read(reader, mapIndex, root, merger);
			} else if (root.getMinZoom() >= MIN_ZOOM && detailed != null) {
				ObfFileInMemory level = new ObfFileInMemory();
				level.putMapObjects(root.getMapZoom(), read(reader, mapIndex, root, null), true);
				TLongObjectHashMap<BinaryMapDataObject> target = level.get(root.getMapZoom());
				merger.mergeLevel(detailed, target, root.getMaxZoom());
				detailed = new ArrayList<>(target.valueCollection());
				File file = new File(output.getAbsoluteFile().getParentFile(),
						output.getName() + "." + levels.size() + "." + mapIndex.getFilePointer() + ".level");
				file.delete();
				try {
					level.writeFile(file, true);
				} catch (SQLException | RTreeException e) {
					throw new IOException(e);
				}
				try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
					MapIndex written = new BinaryMapIndexReader(raf, file).getMapIndexes().get(0);
					levels.add(new Level(root, file, written.getRoots().get(0)));
				}
			}
		}
		return levels;
	}

	private List<BinaryMapDataObject> read(BinaryMapIndexReader reader, MapIndex mapIndex, MapRoot root,
			MapPolygonMerger onlyMergedTypes) throws IOException {
		SearchRequest<BinaryMapDataObject> request = BinaryMapIndexReader.buildSearchRequest(root.getLeft(), root.getRight(),
				root.getTop(), root.getBottom(), root.getMaxZoom(), onlyMergedTypes == null ? null
						: (types, index) -> types.size() == 1 && onlyMergedTypes.isMergedType(index.decodeType(types.get(0))));
		return reader.searchMapIndex(request, mapIndex);
	}

	private void write(RandomAccessFile input, List<MapIndex> mapIndexes, List<Level> levels, File output) throws IOException {
		byte[] buffer = new byte[BinaryInspector.BUFFER_SIZE];
		try (BufferedOutputStream stream = new BufferedOutputStream(new FileOutputStream(output))) {
			CodedOutputStream out = CodedOutputStream.newInstance(stream);
			long position = 0;
			for (MapIndex mapIndex : mapIndexes) {
				long end = mapIndex.getFilePointer() + mapIndex.getLength();
				List<Level> indexLevels = levels.stream().filter(l -> mapIndex.getRoots().contains(l.root))
						.sorted(Comparator.comparingLong(l -> l.root.getFilePointer())).toList();
				if (indexLevels.isEmpty()) {
					continue;
				}
				long length = mapIndex.getLength();
				for (Level level : indexLevels) {
					length += level.newRoot.getLength() - level.root.getLength();
				}
				checkSize(mapIndex.getLength());
				checkSize(length);
				BinaryInspector.copyBinaryPart(out, buffer, input, position, mapIndex.getFilePointer() - SIZE_BYTES - position);
				BinaryInspector.writeInt(out, length);
				position = mapIndex.getFilePointer();
				for (Level level : indexLevels) {
					BinaryInspector.copyBinaryPart(out, buffer, input, position, level.root.getFilePointer() - SIZE_BYTES - position);
					BinaryInspector.writeInt(out, level.newRoot.getLength());
					try (RandomAccessFile file = new RandomAccessFile(level.file, "r")) {
						BinaryInspector.copyBinaryPart(out, buffer, file, level.newRoot.getFilePointer(), level.newRoot.getLength());
					}
					position = level.root.getFilePointer() + level.root.getLength();
				}
				BinaryInspector.copyBinaryPart(out, buffer, input, position, end - position);
				position = end;
			}
			BinaryInspector.copyBinaryPart(out, buffer, input, position, input.length() - position);
			out.flush();
		}
	}

	private void checkSize(long size) {
		if (size > Integer.MAX_VALUE) {
			throw new UnsupportedOperationException("Map section is too big: " + size);
		}
	}
}
