package net.osmand.obf.preparation;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import net.osmand.IProgress;
import net.osmand.binary.MapZooms;
import net.osmand.osm.edit.Entity;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.Relation;
import net.osmand.osm.edit.Way;
import net.osmand.util.Algorithms;
import net.osmand.util.MapUtils;

public class SeaCoastlineTest {

	private static File dir;
	private static File coastlineObf;

	@BeforeClass
	public static void generateCoastlineObf() throws Exception {
		dir = Files.createTempDirectory("sea-coastline").toFile();
		StringBuilder osm = new StringBuilder("<?xml version='1.0' encoding='UTF-8'?>\n<osm version=\"0.6\">\n");
		int points = 7;
		for (int i = 0; i < points; i++) {
			double lat = 50.90 + i * 0.025;
			osm.append("<node id=\"").append(-100 - i).append("\" version=\"1\" lat=\"").append(lat)
					.append("\" lon=\"6.98\"/>\n");
		}
		osm.append("<way id=\"-200\" version=\"1\">\n");
		for (int i = 0; i < points; i++) {
			osm.append("<nd ref=\"").append(-100 - i).append("\"/>\n");
		}
		osm.append("<tag k=\"natural\" v=\"coastline\"/>\n</way>\n</osm>\n");
		File source = new File(dir, "coastline.osm");
		Files.writeString(source.toPath(), osm, StandardCharsets.UTF_8);

		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexMap = true;
		settings.indexAddress = false;
		settings.indexPOI = false;
		settings.indexTransport = false;
		settings.indexRouting = false;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setMapFileName("Coastline.obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, MapZooms.getDefault(), null, null);
		coastlineObf = new File(dir, "Coastline.obf");
	}

	@AfterClass
	public static void removeObf() {
		if (dir != null) {
			Algorithms.removeAllFiles(dir);
		}
	}

	private static int x(double lon) {
		return MapUtils.get31TileNumberX(lon);
	}

	private static int y(double lat) {
		return MapUtils.get31TileNumberY(lat);
	}

	@Test
	public void nearCoastlineIsDetectedOnlyWithin15Km() throws Exception {
		SeaCoastline coastline = new SeaCoastline(coastlineObf);
		assertTrue(coastline.isNearCoastline(x(6.98), y(50.98)));
		assertTrue(coastline.isNearCoastline(x(7.10), y(50.98)));
		assertFalse(coastline.isNearCoastline(x(7.50), y(50.98)));
		assertFalse(coastline.isNearCoastline(x(6.98), y(52.0)));
	}

	private static class TestMapCreator extends IndexVectorMapCreator {

		TestMapCreator(IndexCreatorSettings settings) {
			super(null, null, null, settings, null, null);
		}

		@Override
		SeaCoastline createSeaCoastline() throws IOException {
			return new SeaCoastline(coastlineObf);
		}
	}

	private static OsmDbAccessorContext relationContext(Node... nodes) {
		Map<Long, Node> map = new HashMap<>();
		for (Node n : nodes) {
			map.put(n.getId(), n);
		}
		return new OsmDbAccessorContext() {
			@Override
			public void loadEntityWay(Way e) {
			}

			@Override
			public void loadEntityRelation(Relation e) {
			}

			@Override
			public Map<Long, Node> retrieveAllRelationNodes(Relation e) {
				return map;
			}

			@Override
			public long convertId(Entity e) {
				return e.getId();
			}

			@Override
			public long convertMissingWayId(long id, List<Node> nodes) {
				return id;
			}
		};
	}

	@Test
	public void belongsToSeaForNodeWayAndRelation() throws Exception {
		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.keepOnlySeaObjects = true;
		IndexVectorMapCreator creator = new TestMapCreator(settings);

		assertTrue(creator.belongsToSea(new Node(50.98, 6.98, -1), null));
		assertTrue(creator.belongsToSea(new Node(50.98, 7.10, -2), null));
		assertFalse(creator.belongsToSea(new Node(55.75, 37.62, -3), null));
		assertTrue(creator.belongsToSea(new Node(0, -140, -4), null));

		Way farWay = new Way(-10, List.of(new Node(55.75, 37.62, -11), new Node(55.76, 37.63, -12)));
		assertFalse(creator.belongsToSea(farWay, null));
		Way nearWay = new Way(-11, List.of(new Node(55.75, 37.62, -13), new Node(50.98, 7.10, -14)));
		assertTrue(creator.belongsToSea(nearWay, null));

		assertFalse(creator.belongsToSea(new Relation(-20),
				relationContext(new Node(55.75, 37.62, 1), new Node(55.76, 37.63, 2))));
		assertTrue(creator.belongsToSea(new Relation(-21),
				relationContext(new Node(50.98, 6.98, 3), new Node(55.75, 37.62, 4))));
	}

	@Test
	public void seaFilterIsDisabledByDefault() throws Exception {
		IndexVectorMapCreator creator = new TestMapCreator(new IndexCreatorSettings());
		assertTrue(creator.belongsToSea(new Node(55.75, 37.62, -6), null));
	}
}
