package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import net.osmand.IProgress;
import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.TagValuePair;
import net.osmand.binary.MapZooms;
import net.osmand.binary.ObfConstants;
import net.osmand.data.Amenity;
import net.osmand.osm.MapRenderingTypesEncoder;
import net.osmand.util.Algorithms;
import net.osmand.util.MapUtils;
import rtree.RTree;

/**
 * A route relation with several modes and networks (route=bicycle;foot network=rcn;rwn) must give the same map objects
 * and POI as one relation per mode: the tags of the member way, and a route object with its own type, network and shield
 * for every mode.
 */
@RunWith(Parameterized.class)
public class RouteRelationModesTest {

	private static final double LAT = 53;
	private static final double LON = -8;
	private static final double STEP = 0.1;

	// OsmAnd has rules for operator and place that load the members of a relation, whatever its route is
	private static final String[][] OTHER_TAGS = {{}, {"operator", "Parks"}, {"place", "locality"}};

	// route and network of the relation, then route and network of the separate relations; each with all OTHER_TAGS
	private static final String[][] CASES = {
			{"bicycle;foot", "rcn;rwn", "bicycle", "rcn", "foot", "rwn"},
			{"foot;bicycle", "rcn;rwn", "bicycle", "rcn", "foot", "rwn"},
			{" hiking ; mtb;", "lwn; lcn", "hiking", "lwn", "mtb", "lcn"},
			// a mode doesn't take the network of another mode
			{"hiking;mtb", "lcn", "hiking", null, "mtb", "lcn"},
			{"hiking;horse", "lwn", "hiking", "lwn", "horse", null},
			{"mtb;hiking", null, "hiking", null, "mtb", null},
			// networks that OsmAnd doesn't sort stay with the modes that have no other network
			{"bicycle;hiking", "Wascana Trails", "bicycle", "Wascana Trails", "hiking", "Wascana Trails"},
			{"hiking;road", "lwn;US:NF", "hiking", "lwn", "road", "US:NF"},
			// the first network by relationGroupSort, as for a way in several relations
			{"bicycle", "lcn;ncn", "bicycle", "ncn"},
			{"bicycle", "rcn;rwn", "bicycle", "rcn"},
			// foot is hiking for OsmAnd, one relation is one hiking route
			{"foot;hiking;hiking", "rwn", "hiking", "rwn"},
			{"hiking;foot", "rwn", "hiking", "rwn"},
			// two modes of the same route_type
			{"running;hiking", "lwn", "hiking", "lwn", "running", null},
			// whole values only: bicycle_road is not bicycle, xyz is no route for OsmAnd
			{"bicycle_road;hiking;xyz", "rwn;xrcn", "bicycle_road", "xrcn", "hiking", "rwn"},
			{"bicycle;mtb", "lcn", "bicycle", "lcn", "mtb", "lcn"},
			// OsmAnd has no rule for these modes, so it loads the members of such a relation only if it has another tag
			{"bicycle;inline_skates;xyzfoot", "rcn", "bicycle", "rcn", "inline_skates", null, "xyzfoot", null},
			// a tab and an em space around the only mode that OsmAnd knows
			{"xyz; &#9;foot&#9; ;", "rwn", "foot", "rwn"},
			{"xyz;&#x2003;foot&#x2003;", "rwn", "foot", "rwn"},
			// without a list it is no route for OsmAnd
			{"&#x2003;foot&#x2003;", "rwn", "xyz", "rwn"},
			// empty and repeated networks
			{"bicycle;foot", "; ;", "bicycle", null, "foot", null},
			{"foot;bicycle", "Club;;Club", "bicycle", "Club", "foot", "Club"},
	};

	private static File dir;
	private static BinaryMapIndexReader together;
	private static BinaryMapIndexReader separate;

	private final int index;

	public RouteRelationModesTest(int index, String name) {
		this.index = index;
	}

	@Parameters(name = "{1}")
	public static List<Object[]> cases() {
		List<Object[]> res = new ArrayList<>();
		for (int i = 0; i < CASES.length * OTHER_TAGS.length; i++) {
			String[] values = CASES[i / OTHER_TAGS.length];
			res.add(new Object[]{i, values[0] + " + " + values[1] + " + " + Arrays.toString(OTHER_TAGS[i % OTHER_TAGS.length])});
		}
		return res;
	}

	@BeforeClass
	public static void generateObf() throws Exception {
		dir = Files.createTempDirectory("RouteRelationModesTest").toFile();
		together = generate("Together", false);
		separate = generate("Separate", true);
	}

	@AfterClass
	public static void removeObf() throws Exception {
		if (together != null) {
			together.close();
		}
		if (separate != null) {
			separate.close();
		}
		if (dir != null) {
			Algorithms.removeAllFiles(dir);
		}
	}

	private static BinaryMapIndexReader generate(String name, boolean separateRelations) throws Exception {
		StringBuilder nodes = new StringBuilder();
		StringBuilder ways = new StringBuilder();
		StringBuilder relations = new StringBuilder();
		for (int i = 0; i < CASES.length * OTHER_TAGS.length; i++) {
			String[] values = CASES[i / OTHER_TAGS.length];
			String[] otherTags = OTHER_TAGS[i % OTHER_TAGS.length];
			int id = 100 * (i + 1);
			for (int n = 1; n <= 3; n++) {
				nodes.append(String.format("<node id='%d' lat='%s' lon='%s' version='1'/>%n",
						id + n, LAT + i * STEP, LON + n * 0.002));
			}
			ways.append(String.format("<way id='%d' version='1'><nd ref='%d'/><nd ref='%d'/><nd ref='%d'/>"
					+ "<tag k='highway' v='path'/></way>%n", id, id + 1, id + 2, id + 3));
			int from = separateRelations ? 2 : 0;
			int to = separateRelations ? values.length : 2;
			for (int c = from; c < to; c += 2) {
				relations.append(String.format("<relation id='%d' version='1'><member type='way' ref='%d' role=''/>"
						+ "<tag k='type' v='route'/><tag k='name' v='Ridge Trail'/><tag k='ref' v='R1'/>"
						+ "<tag k='route' v='%s'/>", id + c, id, values[c]));
				if (values[c + 1] != null) {
					relations.append(String.format("<tag k='network' v='%s'/>", values[c + 1]));
				}
				if (otherTags.length > 0) {
					relations.append(String.format("<tag k='%s' v='%s'/>", (Object[]) otherTags));
				}
				relations.append("</relation>\n");
			}
		}
		File source = new File(dir, name + ".osm");
		Files.writeString(source.toPath(), "<?xml version='1.0' encoding='UTF-8'?>\n<osm version='0.6'>\n"
				+ nodes + ways + relations + "</osm>\n");

		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexMap = true;
		settings.indexPOI = true;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setMapFileName(name + ".obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, MapZooms.getDefault(),
				new MapRenderingTypesEncoder(null, name), null);
		RTree.clearCache(); // the cache is shared with the next file
		File obf = new File(dir, name + ".obf");
		return new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
	}

	private List<BinaryMapDataObject> mapObjects(BinaryMapIndexReader reader) throws Exception {
		return reader.searchMapIndex(BinaryMapIndexReader.buildSearchRequest(left(), right(), top(), bottom(), 16, null));
	}

	private int left() {
		return MapUtils.get31TileNumberX(LON - 0.01);
	}

	private int right() {
		return MapUtils.get31TileNumberX(LON + 0.02);
	}

	private int top() {
		return MapUtils.get31TileNumberY(LAT + index * STEP + 0.01);
	}

	private int bottom() {
		return MapUtils.get31TileNumberY(LAT + index * STEP - 0.01);
	}

	private static Map<String, String> tags(BinaryMapDataObject o) {
		Map<String, String> tags = new TreeMap<>();
		for (int[] types : new int[][]{o.getTypes(), o.getAdditionalTypes()}) {
			for (int type : types) {
				TagValuePair pair = o.getMapIndex().decodeType(type);
				tags.put(pair.tag, pair.value == null ? "" : pair.value);
			}
		}
		if (o.getObjectNames() != null) {
			o.getObjectNames().forEachEntry((type, name) -> {
				tags.put(o.getMapIndex().decodeType(type).tag, name);
				return true;
			});
		}
		return tags;
	}

	private List<Amenity> pois(BinaryMapIndexReader reader) throws Exception {
		return reader.searchPoi(BinaryMapIndexReader.buildSearchPoiRequest(left(), right(), top(), bottom(), -1,
				BinaryMapIndexReader.ACCEPT_ALL_POI_TYPE_FILTER, null));
	}

	// everything but the relation ids
	private List<String> describe(BinaryMapIndexReader reader) throws Exception {
		List<String> res = new ArrayList<>();
		for (BinaryMapDataObject o : mapObjects(reader)) {
			Map<String, String> tags = tags(o);
			tags.keySet().removeIf(tag -> tag.endsWith("relation_id") || tag.equals(Amenity.ROUTE_ID));
			res.add("map " + tags);
		}
		for (Amenity a : pois(reader)) {
			Map<String, String> info = new TreeMap<>();
			for (String key : a.getAdditionalInfoKeys()) {
				if (!key.equals(Amenity.ROUTE_ID)) {
					info.put(key, a.getAdditionalInfo(key));
				}
			}
			res.add("poi " + a.getType().getKeyName() + " " + a.getSubType() + " " + a.getName() + " " + info);
		}
		res.sort(null);
		return res;
	}

	@Test
	public void sameAsSeparateRelations() throws Exception {
		assertEquals(String.join("\n", describe(separate)), String.join("\n", describe(together)));
	}

	@Test
	public void everyObjectHasItsOwnId() throws Exception {
		Set<Long> ids = new HashSet<>();
		for (BinaryMapDataObject o : mapObjects(together)) {
			assertTrue("Repeated id " + o.getId(), ids.add(o.getId()));
		}
		Map<Long, String> routeIds = new TreeMap<>();
		for (Amenity a : pois(together)) {
			// a point of a route with place=locality is two POIs
			String routeId = routeIds.putIfAbsent(a.getId(), a.getRouteId());
			assertTrue("Repeated POI id " + a.getId(), routeId == null || routeId.equals(a.getRouteId()));
		}
	}

	@Test
	public void everyModeHasItsOwnRouteId() throws Exception {
		Set<String> mapRoutes = new TreeSet<>();
		for (BinaryMapDataObject o : mapObjects(together)) {
			String routeId = tags(o).get(Amenity.ROUTE_ID);
			if (routeId != null) {
				// the apps join all geometry with the same route_id into one track
				assertTrue("Repeated " + routeId, mapRoutes.add(routeId));
				assertEquals(100 * (index + 1), ObfConstants.getOsmIdFromPrefixedRouteId(routeId));
			}
		}
		Set<String> poiRoutes = new TreeSet<>();
		for (Amenity a : pois(together)) {
			poiRoutes.add(a.getRouteId());
		}
		assertEquals(mapRoutes, poiRoutes);
	}

	@Test
	public void memberWayAndRouteObjectsHaveTheNetworkOfTheirMode() throws Exception {
		if (index >= 2 * OTHER_TAGS.length) {
			return; // bicycle;foot and foot;bicycle
		}
		List<String> routes = new ArrayList<>();
		for (BinaryMapDataObject o : mapObjects(together)) {
			Map<String, String> tags = tags(o);
			if (tags.containsKey("highway")) {
				assertEquals("rcn", tags.get("route_bicycle_1_network"));
				assertEquals("rwn", tags.get("route_hiking_1_network"));
			} else {
				routes.add(tags.get("network") + " " + tags.get("route"));
			}
		}
		routes.sort(null);
		assertEquals(Arrays.asList("rcn bicycle", "rwn null"), routes); // route=foot is no map type
	}
}
