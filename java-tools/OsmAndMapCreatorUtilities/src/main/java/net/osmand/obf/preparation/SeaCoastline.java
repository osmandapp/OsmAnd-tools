package net.osmand.obf.preparation;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.net.URL;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import org.apache.commons.logging.Log;

import gnu.trove.list.array.TIntArrayList;
import gnu.trove.map.hash.TLongObjectHashMap;
import net.osmand.PlatformUtil;
import net.osmand.ResultMatcher;
import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.SearchRequest;
import net.osmand.util.Algorithms;
import net.osmand.util.MapUtils;

/**
 * Coastline of the world basemap, used to keep seamarks that lie at sea or near the coast
 * (keepOnlySeaObjects): an object is near the coast when it is within 15 km of a coastline segment.
 */
public class SeaCoastline implements ResultMatcher<BinaryMapDataObject> {

	private static final Log LOG = PlatformUtil.getLog(SeaCoastline.class);

	private static final String BASEMAP_MINI_FILE = "World_basemap_mini_2.obf";
	private static final String BASEMAP_MINI_URL = "https://download.osmand.net/download?standard=yes&file=" + BASEMAP_MINI_FILE + ".zip";
	private static final int COASTLINE_ZOOM = 13;
	// grid of z9 tiles in 31-bit coordinates
	private static final int CELL_SHIFT = 31 - 9;
	private static final double EQUATOR_METERS = 40075016.686;
	private static final double DISTANCE_METERS = 15000;

	private final TLongObjectHashMap<TIntArrayList> cells = new TLongObjectHashMap<>();
	private int segments;

	public SeaCoastline() throws IOException {
		this(new File(BASEMAP_MINI_FILE));
	}

	SeaCoastline(File basemap) throws IOException {
		long time = System.currentTimeMillis();
		if (!basemap.exists()) {
			download(basemap);
		}
		load(basemap);
		LOG.info(String.format("Sea coastline: %d segments, %d cells, 15 km, %d ms", segments, cells.size(),
				System.currentTimeMillis() - time));
	}

	public boolean isNearCoastline(int x31, int y31) {
		double lat = MapUtils.get31LatitudeY(y31);
		// meters per 31-bit unit at this latitude (Mercator scale is the same along x and y)
		double metersPerUnit = EQUATOR_METERS * Math.cos(Math.toRadians(lat)) / (1L << 31);
		if (metersPerUnit <= 0) {
			return false;
		}
		double radius = DISTANCE_METERS / metersPerUnit;
		double radius2 = radius * radius;
		int cx1 = (int) (Math.max(0, (long) (x31 - radius)) >> CELL_SHIFT);
		int cx2 = (int) (Math.min(Integer.MAX_VALUE, (long) (x31 + radius)) >> CELL_SHIFT);
		int cy1 = (int) (Math.max(0, (long) (y31 - radius)) >> CELL_SHIFT);
		int cy2 = (int) (Math.min(Integer.MAX_VALUE, (long) (y31 + radius)) >> CELL_SHIFT);
		for (int cx = cx1; cx <= cx2; cx++) {
			for (int cy = cy1; cy <= cy2; cy++) {
				TIntArrayList list = cells.get(cellKey(cx, cy));
				if (list == null) {
					continue;
				}
				int size = list.size();
				for (int i = 0; i < size; i += 4) {
					if (distance2(x31, y31, list.get(i), list.get(i + 1), list.get(i + 2), list.get(i + 3)) <= radius2) {
						return true;
					}
				}
			}
		}
		return false;
	}

	private static double distance2(double px, double py, double x1, double y1, double x2, double y2) {
		double dx = x2 - x1, dy = y2 - y1;
		double len2 = dx * dx + dy * dy;
		double t = len2 == 0 ? 0 : ((px - x1) * dx + (py - y1) * dy) / len2;
		t = Math.max(0, Math.min(1, t));
		double ex = x1 + t * dx - px, ey = y1 + t * dy - py;
		return ex * ex + ey * ey;
	}

	private static long cellKey(int cx, int cy) {
		return ((long) cx << 32) | cy;
	}

	private void addSegment(int x1, int y1, int x2, int y2) {
		int cx1 = Math.min(x1, x2) >> CELL_SHIFT;
		int cx2 = Math.max(x1, x2) >> CELL_SHIFT;
		int cy1 = Math.min(y1, y2) >> CELL_SHIFT;
		int cy2 = Math.max(y1, y2) >> CELL_SHIFT;
		for (int cx = cx1; cx <= cx2; cx++) {
			for (int cy = cy1; cy <= cy2; cy++) {
				long key = cellKey(cx, cy);
				TIntArrayList list = cells.get(key);
				if (list == null) {
					list = new TIntArrayList();
					cells.put(key, list);
				}
				list.add(x1);
				list.add(y1);
				list.add(x2);
				list.add(y2);
			}
		}
		segments++;
	}

	private void load(File basemap) throws IOException {
		try (RandomAccessFile raf = new RandomAccessFile(basemap, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(raf, basemap);
			SearchRequest<BinaryMapDataObject> req = BinaryMapIndexReader.buildSearchRequest(0, Integer.MAX_VALUE, 0,
					Integer.MAX_VALUE, COASTLINE_ZOOM, null, this);
			reader.searchMapIndex(req);
			reader.close();
		}
		if (segments == 0) {
			throw new IOException("No coastline in " + basemap);
		}
	}

	@Override
	public boolean publish(BinaryMapDataObject o) {
		if (o.containsType(o.getMapIndex().coastlineEncodingType)) {
			for (int i = 1; i < o.getPointsLength(); i++) {
				addSegment(o.getPoint31XTile(i - 1), o.getPoint31YTile(i - 1), o.getPoint31XTile(i),
						o.getPoint31YTile(i));
			}
		}
		return false;
	}

	@Override
	public boolean isCancelled() {
		return false;
	}

	private void download(File basemap) throws IOException {
		LOG.info("Downloading " + BASEMAP_MINI_URL + " to " + basemap.getAbsolutePath());
		File tmp = new File(basemap.getAbsolutePath() + ".part");
		try (ZipInputStream zis = new ZipInputStream(new URL(BASEMAP_MINI_URL).openStream())) {
			ZipEntry entry;
			while ((entry = zis.getNextEntry()) != null) {
				if (entry.getName().endsWith(".obf")) {
					try (OutputStream out = new FileOutputStream(tmp)) {
						Algorithms.streamCopy(zis, out);
					}
					if (!tmp.renameTo(basemap)) {
						throw new IOException("Cannot rename " + tmp + " to " + basemap);
					}
					return;
				}
			}
		}
		tmp.delete();
		throw new IOException("No .obf in " + BASEMAP_MINI_URL);
	}
}
