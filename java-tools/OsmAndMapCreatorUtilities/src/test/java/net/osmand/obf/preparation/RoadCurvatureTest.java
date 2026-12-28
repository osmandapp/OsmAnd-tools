package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import net.osmand.osm.MapRenderingTypesEncoder;
import net.osmand.osm.MapRoutingTypes;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.Way;

public class RoadCurvatureTest {

	private static final double LAT = 46.5, LON = 11.4;
	private static final Map<String, String> ROAD = Map.of("highway", "secondary", "ref", "SS1");

	@Test
	public void straightRoadIsZero() {
		assertEquals("0", single(ROAD, line(100, i -> 0)));
	}

	@Test
	public void drawingJitterIsNotABend() {
		assertEquals("0", single(ROAD, line(100, i -> i % 2)));
	}

	@Test
	public void wideBendsAreLessCurvyThanSerpentine() {
		String wide = single(ROAD, line(200, i -> 40 * Math.sin(i / 10.0)));
		assertEquals("4", single(ROAD, line(200, i -> 40 * Math.sin(i / 3.0))));
		assertTrue("wide " + wide, wide.compareTo("4") < 0);
	}

	@Test
	public void classDoesNotDependOnSplitAndDirectionOfWays() {
		List<Node> road = line(200, i -> 40 * Math.sin(i / 3.0));
		List<Node> end = new ArrayList<>(road.subList(10, 200));
		Collections.reverse(end);
		RoadCurvature curvature = calculate(way(1, ROAD, road.subList(0, 11)), way(2, ROAD, end));
		assertEquals("4", curvature.getType(1).getValue());
		assertEquals("4", curvature.getType(2).getValue());
	}

	@Test
	public void sideRoadIsNotJoinedAtFork() {
		List<Node> road = line(200, i -> 40 * Math.sin(i / 3.0));
		Node fork = road.get(100);
		List<Node> side = new ArrayList<>(List.of(fork));
		for (int i = 1; i < 100; i++) {
			side.add(new Node(fork.getLatitude() + i * 1e-4, fork.getLongitude(), 1000 + i));
		}
		RoadCurvature curvature = calculate(way(1, ROAD, road.subList(0, 101)), way(2, ROAD, road.subList(100, 200)),
				way(3, ROAD, side));
		assertEquals("4", curvature.getType(1).getValue());
		assertEquals("4", curvature.getType(2).getValue());
		assertEquals("0", curvature.getType(3).getValue());
	}

	@Test
	public void copyHasTheClassOfItsSource() {
		RoadCurvature curvature = new RoadCurvature();
		curvature.addRoad(way(1, ROAD, line(200, i -> 40 * Math.sin(i / 3.0))));
		curvature.addCopy(2, 1);
		curvature.calculate(new MapRoutingTypes(new MapRenderingTypesEncoder("test")));
		assertEquals("4", curvature.getType(2).getValue());
	}

	@Test
	public void otherRoadsGetNoClass() {
		List<Node> line = line(100, i -> 0);
		assertNull(single(Map.of("highway", "residential"), line));
		assertNull(single(Map.of("highway", "motorway"), line));
		assertNull(single(Map.of("highway", "tertiary", "surface", "gravel"), line));
		assertNull(single(Map.of("highway", "tertiary", "junction", "roundabout"), line));
	}

	private interface Offset {
		double meters(int i);
	}

	private String single(Map<String, String> tags, List<Node> line) {
		RoadCurvature curvature = calculate(way(1, tags, line));
		return curvature.getType(1) == null ? null : curvature.getType(1).getValue();
	}

	private RoadCurvature calculate(Way... ways) {
		RoadCurvature curvature = new RoadCurvature();
		for (Way w : ways) {
			curvature.addRoad(w);
		}
		curvature.calculate(new MapRoutingTypes(new MapRenderingTypesEncoder("test")));
		return curvature;
	}

	private Way way(long id, Map<String, String> tags, List<Node> nodes) {
		Way way = new Way(id, nodes);
		tags.forEach(way::putTag);
		return way;
	}

	private List<Node> line(int points, Offset offset) {
		double latMeter = 1 / 111320.0, lonMeter = latMeter / Math.cos(Math.toRadians(LAT));
		List<Node> res = new ArrayList<>();
		for (int i = 0; i < points; i++) {
			res.add(new Node(LAT + offset.meters(i) * latMeter, LON + 10 * i * lonMeter, i + 1));
		}
		return res;
	}
}
