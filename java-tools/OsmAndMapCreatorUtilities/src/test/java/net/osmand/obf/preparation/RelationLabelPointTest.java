package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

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
import net.osmand.util.MapUtils;

/**
 * A boundary relation with relationLabel="true" types (Irish townlands: type=boundary, admin_level=10,
 * place=locality, locality=townland) gets one label point, unless a place node with the same name is
 * already inside the relation. The label point must not fall into a hole of the polygon.
 */
public class RelationLabelPointTest {

	private static File dir;
	private static BinaryMapIndexReader reader;

	// A: relation Foo with a same-name locality node inside - only the node stays
	// B: relation Bar without a node - the relation label point stays
	// C: relation Baz with a same-name node outside - the relation label point stays
	// D: relation Qux with a same-name village node inside - only the node stays
	// E: relation Quux with a hole in the middle - the label point must not fall into the hole
	// F: relation Gael with a node matching its name:en inside - only the node stays
	private static final String FIXTURE = """
			<?xml version='1.0' encoding='UTF-8'?>
			<osm version="0.6">
			 <node id="-101" lat="53.005" lon="-8.005" version="1"/>
			 <node id="-102" lat="53.005" lon="-7.995" version="1"/>
			 <node id="-103" lat="52.995" lon="-7.995" version="1"/>
			 <node id="-104" lat="52.995" lon="-8.005" version="1"/>
			 <node id="-301" lat="53.000" lon="-8.000" version="1">
			  <tag k="place" v="locality"/>
			  <tag k="name" v="Foo"/>
			 </node>
			 <node id="-111" lat="53.005" lon="-8.105" version="1"/>
			 <node id="-112" lat="53.005" lon="-8.095" version="1"/>
			 <node id="-113" lat="52.995" lon="-8.095" version="1"/>
			 <node id="-114" lat="52.995" lon="-8.105" version="1"/>
			 <node id="-121" lat="53.005" lon="-8.205" version="1"/>
			 <node id="-122" lat="53.005" lon="-8.195" version="1"/>
			 <node id="-123" lat="52.995" lon="-8.195" version="1"/>
			 <node id="-124" lat="52.995" lon="-8.205" version="1"/>
			 <node id="-321" lat="53.000" lon="-8.300" version="1">
			  <tag k="place" v="locality"/>
			  <tag k="name" v="Baz"/>
			 </node>
			 <node id="-131" lat="53.005" lon="-8.405" version="1"/>
			 <node id="-132" lat="53.005" lon="-8.395" version="1"/>
			 <node id="-133" lat="52.995" lon="-8.395" version="1"/>
			 <node id="-134" lat="52.995" lon="-8.405" version="1"/>
			 <node id="-331" lat="53.000" lon="-8.400" version="1">
			  <tag k="place" v="village"/>
			  <tag k="name" v="Qux"/>
			 </node>
			 <node id="-141" lat="53.005" lon="-8.605" version="1"/>
			 <node id="-142" lat="53.005" lon="-8.595" version="1"/>
			 <node id="-143" lat="52.995" lon="-8.595" version="1"/>
			 <node id="-144" lat="52.995" lon="-8.605" version="1"/>
			 <node id="-145" lat="53.001" lon="-8.601" version="1"/>
			 <node id="-146" lat="53.001" lon="-8.599" version="1"/>
			 <node id="-147" lat="52.999" lon="-8.599" version="1"/>
			 <node id="-148" lat="52.999" lon="-8.601" version="1"/>
			 <node id="-151" lat="53.005" lon="-8.705" version="1"/>
			 <node id="-152" lat="53.005" lon="-8.695" version="1"/>
			 <node id="-153" lat="52.995" lon="-8.695" version="1"/>
			 <node id="-154" lat="52.995" lon="-8.705" version="1"/>
			 <node id="-351" lat="53.000" lon="-8.700" version="1">
			  <tag k="place" v="locality"/>
			  <tag k="name" v="Gael Gall"/>
			 </node>
			 <way id="-201" version="1">
			  <nd ref="-101"/><nd ref="-102"/><nd ref="-103"/><nd ref="-104"/><nd ref="-101"/>
			 </way>
			 <way id="-202" version="1">
			  <nd ref="-111"/><nd ref="-112"/><nd ref="-113"/><nd ref="-114"/><nd ref="-111"/>
			 </way>
			 <way id="-203" version="1">
			  <nd ref="-121"/><nd ref="-122"/><nd ref="-123"/><nd ref="-124"/><nd ref="-121"/>
			 </way>
			 <way id="-204" version="1">
			  <nd ref="-131"/><nd ref="-132"/><nd ref="-133"/><nd ref="-134"/><nd ref="-131"/>
			 </way>
			 <way id="-205" version="1">
			  <nd ref="-141"/><nd ref="-142"/><nd ref="-143"/><nd ref="-144"/><nd ref="-141"/>
			 </way>
			 <way id="-206" version="1">
			  <nd ref="-145"/><nd ref="-146"/><nd ref="-147"/><nd ref="-148"/><nd ref="-145"/>
			 </way>
			 <way id="-207" version="1">
			  <nd ref="-151"/><nd ref="-152"/><nd ref="-153"/><nd ref="-154"/><nd ref="-151"/>
			 </way>
			 <relation id="-301" version="1">
			  <member type="way" ref="-201" role="outer"/>
			  <tag k="type" v="boundary"/>
			  <tag k="boundary" v="administrative"/>
			  <tag k="admin_level" v="10"/>
			  <tag k="place" v="locality"/>
			  <tag k="locality" v="townland"/>
			  <tag k="name" v="Foo"/>
			 </relation>
			 <relation id="-302" version="1">
			  <member type="way" ref="-202" role="outer"/>
			  <tag k="type" v="boundary"/>
			  <tag k="boundary" v="administrative"/>
			  <tag k="admin_level" v="10"/>
			  <tag k="place" v="locality"/>
			  <tag k="locality" v="townland"/>
			  <tag k="name" v="Bar"/>
			 </relation>
			 <relation id="-303" version="1">
			  <member type="way" ref="-203" role="outer"/>
			  <tag k="type" v="boundary"/>
			  <tag k="boundary" v="administrative"/>
			  <tag k="admin_level" v="10"/>
			  <tag k="place" v="locality"/>
			  <tag k="locality" v="townland"/>
			  <tag k="name" v="Baz"/>
			 </relation>
			 <relation id="-304" version="1">
			  <member type="way" ref="-204" role="outer"/>
			  <tag k="type" v="boundary"/>
			  <tag k="boundary" v="administrative"/>
			  <tag k="admin_level" v="10"/>
			  <tag k="place" v="locality"/>
			  <tag k="locality" v="townland"/>
			  <tag k="name" v="Qux"/>
			 </relation>
			 <relation id="-305" version="1">
			  <member type="way" ref="-205" role="outer"/>
			  <member type="way" ref="-206" role="inner"/>
			  <tag k="type" v="boundary"/>
			  <tag k="boundary" v="administrative"/>
			  <tag k="admin_level" v="10"/>
			  <tag k="place" v="locality"/>
			  <tag k="locality" v="townland"/>
			  <tag k="name" v="Quux"/>
			 </relation>
			 <relation id="-306" version="1">
			  <member type="way" ref="-207" role="outer"/>
			  <tag k="type" v="boundary"/>
			  <tag k="boundary" v="administrative"/>
			  <tag k="admin_level" v="10"/>
			  <tag k="place" v="locality"/>
			  <tag k="locality" v="townland"/>
			  <tag k="name" v="Gael"/>
			  <tag k="name:en" v="Gael Gall"/>
			 </relation>
			</osm>
			""";

	private static File writeRenderingTypes(File targetDir) throws Exception {
		// the default rendering types with relationLabel="true" on place=locality
		String renderingTypes;
		try (InputStream is = RelationLabelPointTest.class.getResourceAsStream("/net/osmand/osm/rendering_types.xml")) {
			renderingTypes = new String(is.readAllBytes(), StandardCharsets.UTF_8);
		}
		// the default rendering types mark place=locality with relationLabel="true" (Irish townlands);
		// patch a snapshot from before that change so the test works with both
		String patched = "<type tag=\"place\" value=\"locality\" minzoom=\"10\" order=\"1\" relationLabel=\"true\"/>";
		String withFlag = renderingTypes.contains(patched) ? renderingTypes
				: renderingTypes.replace(
						"<type tag=\"place\" value=\"locality\" minzoom=\"10\" order=\"1\"/>", patched);
		assertTrue("place=locality with relationLabel is not in the default rendering types",
				withFlag.contains(patched));
		File renderingTypesFile = new File(targetDir, "rendering_types.xml");
		Files.writeString(renderingTypesFile.toPath(), withFlag, StandardCharsets.UTF_8);
		return renderingTypesFile;
	}

	@BeforeClass
	public static void generateObf() throws Exception {
		dir = Files.createTempDirectory("relation-label").toFile();
		File source = new File(dir, "RelationLabel.osm");
		Files.writeString(source.toPath(), FIXTURE, StandardCharsets.UTF_8);
		File renderingTypesFile = writeRenderingTypes(dir);

		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexMap = true;
		settings.indexAddress = false;
		settings.indexPOI = false;
		settings.indexTransport = false;
		settings.indexRouting = false;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setMapFileName("RelationLabel.obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, MapZooms.getDefault(),
				new MapRenderingTypesEncoder(renderingTypesFile.getAbsolutePath(), "RelationLabel"), null);

		reader = new BinaryMapIndexReader(new RandomAccessFile(new File(dir, "RelationLabel.obf"), "r"),
				new File(dir, "RelationLabel.obf"));
	}

	@AfterClass
	public static void removeObf() throws Exception {
		if (reader != null) {
			reader.close();
		}
		if (dir != null) {
			Algorithms.removeAllFiles(dir);
		}
	}

	private static List<BinaryMapDataObject> placePoints(double topLat, double leftLon, double bottomLat, double rightLon)
			throws Exception {
		return placePoints(reader, topLat, leftLon, bottomLat, rightLon);
	}

	private static List<BinaryMapDataObject> placePoints(BinaryMapIndexReader indexReader,
			double topLat, double leftLon, double bottomLat, double rightLon) throws Exception {
		List<BinaryMapDataObject> res = new ArrayList<>();
		int left = MapUtils.get31TileNumberX(leftLon);
		int right = MapUtils.get31TileNumberX(rightLon);
		int top = MapUtils.get31TileNumberY(topLat);
		int bottom = MapUtils.get31TileNumberY(bottomLat);
		List<BinaryMapDataObject> objects = indexReader.searchMapIndex(
				BinaryMapIndexReader.buildSearchRequest(left, right, top, bottom, 16, null));
		for (BinaryMapDataObject o : objects) {
			for (int type : o.getTypes()) {
				TagValuePair pair = o.getMapIndex().decodeType(type);
				if (pair != null && "place".equals(pair.tag)) {
					res.add(o);
					break;
				}
			}
		}
		return res;
	}

	@Test
	public void sameNameLocalityNodeInsideSkipsTheRelationPoint() throws Exception {
		// A: the node at 53.000,-8.000 stays, the relation point of Foo must be skipped
		assertEquals(1, placePoints(53.01, -8.01, 52.99, -7.99).size());
	}

	@Test
	public void relationPointIsCreatedWithoutAnyNode() throws Exception {
		// B: Bar has no place node, the relation point must stay
		assertEquals(1, placePoints(53.01, -8.11, 52.99, -8.09).size());
	}

	@Test
	public void sameNameNodeOutsideKeepsTheRelationPoint() throws Exception {
		// C: the node of Baz at 53.000,-8.300 is outside the relation, both points must stay
		assertEquals(2, placePoints(53.01, -8.31, 52.99, -8.19).size());
	}

	@Test
	public void sameNameVillageNodeInsideSkipsTheRelationPoint() throws Exception {
		// D: the village node at 53.000,-8.400 stays, the relation point of Qux must be skipped
		assertEquals(1, placePoints(53.01, -8.41, 52.99, -8.39).size());
	}

	@Test
	public void sameNameEnglishNameInsideSkipsTheRelationPoint() throws Exception {
		// F: the node at 53.000,-8.700 matches the relation name:en
		assertEquals(1, placePoints(53.01, -8.71, 52.99, -8.69).size());
	}

	@Test
	public void skipRelationLabelPointsSkipsBoundaryLabelPoints() throws Exception {
		File liveDir = new File(dir, "live");
		assertTrue(liveDir.mkdirs());
		File source = new File(liveDir, "RelationLabelLive.osm");
		Files.writeString(source.toPath(), FIXTURE, StandardCharsets.UTF_8);
		File renderingTypesFile = writeRenderingTypes(liveDir);

		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexMap = true;
		settings.indexAddress = false;
		settings.indexPOI = false;
		settings.indexTransport = false;
		settings.indexRouting = false;
		settings.skipRelationLabelPoints = true;
		IndexCreator creator = new IndexCreator(liveDir, settings);
		creator.setMapFileName("RelationLabelLive.obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, MapZooms.getDefault(),
				new MapRenderingTypesEncoder(renderingTypesFile.getAbsolutePath(), "RelationLabelLive"), null);

		File obf = new File(liveDir, "RelationLabelLive.obf");
		BinaryMapIndexReader liveReader = new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
		try {
			assertEquals(1, placePoints(liveReader, 53.01, -8.01, 52.99, -7.99).size()); // Foo node
			assertEquals(0, placePoints(liveReader, 53.01, -8.11, 52.99, -8.09).size()); // Bar relation skipped
			assertEquals(1, placePoints(liveReader, 53.01, -8.31, 52.99, -8.19).size()); // Baz node only
			assertEquals(1, placePoints(liveReader, 53.01, -8.41, 52.99, -8.39).size()); // Qux node only
			assertEquals(0, placePoints(liveReader, 53.01, -8.61, 52.99, -8.59).size()); // Quux relation skipped
			assertEquals(1, placePoints(liveReader, 53.01, -8.71, 52.99, -8.69).size()); // Gael node only
		} finally {
			liveReader.close();
		}
	}

	@Test
	public void relationPointDoesNotFallIntoAHole() throws Exception {
		// E: the only point of Quux must be outside the hole 52.999..53.001, -8.601..-8.599
		List<BinaryMapDataObject> points = placePoints(53.01, -8.61, 52.99, -8.59);
		assertEquals(1, points.size());
		BinaryMapDataObject point = points.get(0);
		double lat = MapUtils.get31LatitudeY(point.getPoint31YTile(0));
		double lon = MapUtils.get31LongitudeX(point.getPoint31XTile(0));
		assertTrue("label point " + lat + "," + lon + " falls into the hole",
				lat > 53.0011 || lat < 52.9989 || lon > -8.5989 || lon < -8.6011);
	}
}
