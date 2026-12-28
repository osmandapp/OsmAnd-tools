package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Map;

import org.junit.Test;

import net.osmand.util.MapUtils;

public class RoadCurvatureTest {

	private static final double LAT = 46.5, LON = 11.4;
	private static final Map<String, String> ROAD = Map.of("highway", "secondary", "ref", "SS1");

	@Test
	public void straightRoadIsZero() {
		assertEquals(0, single(ROAD, line(100, i -> 0)));
	}

	@Test
	public void drawingJitterIsNotABend() {
		assertEquals(0, single(ROAD, line(100, i -> i % 2)));
	}

	@Test
	public void wideBendsAreLessCurvyThanSerpentine() {
		int wide = single(ROAD, line(200, i -> 40 * Math.sin(i / 10.0)));
		int serpentine = single(ROAD, line(200, i -> 40 * Math.sin(i / 3.0)));
		assertEquals(4, serpentine);
		assertTrue("wide " + wide, wide < serpentine);
	}

	@Test
	public void classDoesNotDependOnSplitAndDirectionOfWays() {
		int[][] road = line(200, i -> 40 * Math.sin(i / 3.0));
		int[][] first = part(road, 0, 11), second = part(road, 10, 200);
		for (int[] c : second) {
			for (int i = 0, j = c.length - 1; i < j; i++, j--) {
				int t = c[i];
				c[i] = c[j];
				c[j] = t;
			}
		}
		RoadCurvature curvature = new RoadCurvature();
		curvature.addRoad(1, ROAD, first[0], first[1]);
		curvature.addRoad(2, ROAD, second[0], second[1]);
		curvature.calculate();
		assertEquals(4, curvature.getCurvature(1));
		assertEquals(4, curvature.getCurvature(2));
	}

	@Test
	public void otherRoadsGetNoClass() {
		int[][] line = line(100, i -> 0);
		assertEquals(-1, single(Map.of("highway", "residential"), line));
		assertEquals(-1, single(Map.of("highway", "motorway"), line));
		assertEquals(-1, single(Map.of("highway", "tertiary", "surface", "gravel"), line));
		assertEquals(-1, single(Map.of("highway", "tertiary", "junction", "roundabout"), line));
	}

	private interface Offset {
		double meters(int i);
	}

	private int single(Map<String, String> tags, int[][] line) {
		RoadCurvature curvature = new RoadCurvature();
		curvature.addRoad(1, tags, line[0], line[1]);
		curvature.calculate();
		return curvature.getCurvature(1);
	}

	private int[][] line(int points, Offset offset) {
		double latMeter = 1 / 111320.0, lonMeter = latMeter / Math.cos(Math.toRadians(LAT));
		int[][] res = new int[2][points];
		for (int i = 0; i < points; i++) {
			res[0][i] = MapUtils.get31TileNumberX(LON + 10 * i * lonMeter);
			res[1][i] = MapUtils.get31TileNumberY(LAT + offset.meters(i) * latMeter);
		}
		return res;
	}

	private int[][] part(int[][] line, int from, int to) {
		return new int[][] { Arrays.copyOfRange(line[0], from, to), Arrays.copyOfRange(line[1], from, to) };
	}
}
