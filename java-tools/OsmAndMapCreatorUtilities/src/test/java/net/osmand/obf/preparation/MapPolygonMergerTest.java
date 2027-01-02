package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.List;
import java.util.Locale;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import net.osmand.IProgress;
import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.TagValuePair;
import net.osmand.binary.MapZooms;
import net.osmand.osm.MapRenderingTypesEncoder;
import net.osmand.util.Algorithms;

public class MapPolygonMergerTest {

	private static final double LAT = 52.2;
	private static final double LON = 4.9;

	private static File dir;
	private static File plain;
	private static File merged;

	private static class Osm {
		final StringBuilder nodes = new StringBuilder();
		final StringBuilder ways = new StringBuilder();
		int id = 1;

		void rect(double x, double y, double width, double height, String... tags) {
			double mLat = 1 / 111320d;
			double mLon = mLat / Math.cos(Math.toRadians(LAT));
			double[][] corners = {{x, y}, {x + width, y}, {x + width, y + height}, {x, y + height}};
			StringBuilder way = new StringBuilder("<way id=\"" + id++ + "\" version=\"1\">");
			int first = id;
			for (double[] c : corners) {
				nodes.append(String.format(Locale.US, "<node id=\"%d\" lat=\"%.7f\" lon=\"%.7f\" version=\"1\"/>%n", id,
						LAT + c[1] * mLat, LON + c[0] * mLon));
				way.append("<nd ref=\"").append(id++).append("\"/>");
			}
			way.append("<nd ref=\"").append(first).append("\"/>");
			for (int i = 0; i < tags.length; i += 2) {
				way.append("<tag k=\"").append(tags[i]).append("\" v=\"").append(tags[i + 1]).append("\"/>");
			}
			ways.append(way).append("</way>\n");
		}
	}

	@BeforeClass
	public static void setUp() throws Exception {
		dir = Files.createTempDirectory("polygon-merger").toFile();
		Osm osm = new Osm();
		for (int i = 0; i < 20; i++) {
			osm.rect(0, i * 35, 600, 30, "landuse", "meadow", "name", "Strip " + i);
		}
		osm.rect(5000, 0, 2000, 2000, "landuse", "meadow", "name", "Big meadow");
		osm.rect(7005, 0, 600, 600, "landuse", "meadow");
		osm.rect(10000, 0, 1000, 1000, "landuse", "meadow");
		for (int i = 0; i < 10; i++) {
			osm.rect(0, 5000 + i * 10, 600, 3, "natural", "water");
		}
		osm.rect(5000, 5000, 400, 400, "natural", "wood");
		osm.rect(5405, 5000, 400, 400, "natural", "wood", "layer", "1");
		File source = new File(dir, "test.osm");
		Files.writeString(source.toPath(), "<?xml version='1.0' encoding='UTF-8'?>\n<osm version=\"0.6\">\n"
				+ osm.nodes + osm.ways + "</osm>\n");
		plain = generate(source, "plain.obf", false);
		merged = generate(source, "merged.obf", true);
	}

	@AfterClass
	public static void tearDown() {
		Algorithms.removeAllFiles(dir);
	}

	@Test
	public void mergesNeighboursAndRemovesSmallNames() throws Exception {
		assertEquals(20, count(read(plain, 12), "meadow", 0, 1000));
		List<Obj> strips = filter(read(merged, 12), "meadow", 0, 1000);
		assertEquals(1, strips.size());
		assertEquals("", strips.get(0).name);
		assertTrue(strips.get(0).height > 680);
	}

	@Test
	public void keepsDetailedLevel() throws Exception {
		assertEquals(20, count(read(merged, 15), "meadow", 0, 1000));
	}

	@Test
	public void keepsBigNamedPolygon() throws Exception {
		List<Obj> big = filter(read(merged, 12), "meadow", 4900, 8000);
		assertEquals(2, big.size());
		assertEquals(1, big.stream().filter(o -> "Big meadow".equals(o.name)).count());
	}

	@Test
	public void keepsPolygonWithoutNeighbours() throws Exception {
		assertEquals(1, count(read(merged, 12), "meadow", 9900, 12000));
	}

	@Test
	public void doesNotMergeDitchesAndLayers() throws Exception {
		assertEquals(count(read(plain, 12), "water", 0, 1000), count(read(merged, 12), "water", 0, 1000));
		assertEquals(2, count(read(merged, 12), "wood", 4900, 6000));
	}

	private record Obj(String type, String name, double x, double height) {
	}

	private static int count(List<Obj> objects, String type, double minX, double maxX) {
		return filter(objects, type, minX, maxX).size();
	}

	private static List<Obj> filter(List<Obj> objects, String type, double minX, double maxX) {
		return objects.stream().filter(o -> o.type.equals(type) && o.x > minX - 100 && o.x < maxX).toList();
	}

	private static List<Obj> read(File file, int zoom) throws Exception {
		try (RandomAccessFile raf = new RandomAccessFile(file, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(raf, file);
			return reader.searchMapIndex(BinaryMapIndexReader.buildSearchRequest(0, Integer.MAX_VALUE, 0,
					Integer.MAX_VALUE, zoom, null)).stream().map(MapPolygonMergerTest::toObj).toList();
		}
	}

	private static Obj toObj(BinaryMapDataObject o) {
		double minX = Double.MAX_VALUE;
		double minY = Double.MAX_VALUE;
		double maxY = 0;
		double meter = Math.pow(2, 31) / (40075016.7 * Math.cos(Math.toRadians(LAT)));
		double startX = (LON + 180) / 360 * Math.pow(2, 31);
		for (int i = 0; i < o.getPointsLength(); i++) {
			minX = Math.min(minX, o.getPoint31XTile(i));
			minY = Math.min(minY, o.getPoint31YTile(i));
			maxY = Math.max(maxY, o.getPoint31YTile(i));
		}
		TagValuePair type = o.getMapIndex().decodeType(o.getTypes()[0]);
		return new Obj(type.value, o.getName(), (minX - startX) / meter, (maxY - minY) / meter);
	}

	private static File generate(File source, String name, boolean mergePolygons) throws Exception {
		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexMap = true;
		settings.mergePolygons = mergePolygons;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setMapFileName(name);
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, MapZooms.getDefault(),
				new MapRenderingTypesEncoder(null, name), null);
		return new File(dir, name);
	}
}
