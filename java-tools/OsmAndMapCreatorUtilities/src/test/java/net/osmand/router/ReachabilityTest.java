package net.osmand.router;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;

import org.junit.Test;

import net.osmand.data.LatLon;
import net.osmand.router.ReachabilityGlide.GlideParams;

public class ReachabilityTest {

	private static final int SIZE = 1000;
	private static final int CENTER = SIZE / 2;
	private static final double CELL = 40;

	private static ReachabilityGrid flatGrid() {
		ReachabilityGrid g = new ReachabilityGrid(-CENTER * CELL, CENTER * CELL, CELL, SIZE, SIZE);
		Arrays.fill(g.scale, 1);
		return g;
	}

	private static GlideParams glide(double altitude, double windSpeed, double windFrom) {
		GlideParams p = new GlideParams();
		p.altitude = altitude;
		p.ratio = 9;
		p.airspeed = 33;
		p.windSpeed = windSpeed;
		p.windFrom = windFrom;
		p.margin = 100;
		return p;
	}

	private static double glideMismatch(GlideParams p) throws InterruptedException {
		ReachabilityGrid g = flatGrid();
		float[] res = new ReachabilityGlide(g, p).calculate(g.idx(CENTER, CENTER), null);
		double t = (p.altitude - p.margin) / (p.airspeed / p.ratio), radius = p.airspeed * t / CELL;
		double wx = -p.windSpeed * Math.sin(Math.toRadians(p.windFrom)) * t / CELL;
		double wy = p.windSpeed * Math.cos(Math.toRadians(p.windFrom)) * t / CELL;
		int expected = 0, wrong = 0;
		for (int r = 0; r < SIZE; r++) {
			for (int c = 0; c < SIZE; c++) {
				boolean inside = Math.hypot(c - CENTER - wx, r - CENTER - wy) <= radius;
				expected += inside ? 1 : 0;
				wrong += inside != (res[g.idx(c, r)] != ReachabilityGrid.NONE) ? 1 : 0;
			}
		}
		return (double) wrong / expected;
	}

	@Test
	public void glideOverFlatGroundIsCircle() throws InterruptedException {
		assertTrue(glideMismatch(glide(1100, 0, 0)) < 0.001);
	}

	@Test
	public void glideWithWindIsShiftedCircle() throws InterruptedException {
		assertTrue(glideMismatch(glide(1100, 10, 270)) < 0.001);
	}

	@Test
	public void glideGoesAroundWall() throws InterruptedException {
		ReachabilityGrid g = flatGrid();
		for (int r = CENTER - 79; r < SIZE; r++) {
			g.ele[g.idx(CENTER + 60, r)] = 5000;
		}
		float[] res = new ReachabilityGlide(g, glide(1600, 0, 0)).calculate(g.idx(CENTER, CENTER), null);
		assertEquals(1600 - 2 * Math.hypot(60, 80) * CELL / 9, res[g.idx(CENTER + 120, CENTER)], 2);
	}

	@Test
	public void walkOverFlatGroundIsAlmostCircle() throws InterruptedException {
		ReachabilityGrid g = flatGrid();
		float[] res = new ReachabilityWalk(g, true, true, 18000).calculate(new LatLon(g.lat(CENTER + 0.5), g.lon(CENTER + 0.5)), null);
		for (int i = 0; i < 360; i++) {
			int c = CENTER + (int) Math.rint(200 * Math.cos(Math.toRadians(i)));
			int r = CENTER + (int) Math.rint(200 * Math.sin(Math.toRadians(i)));
			double exact = Math.hypot(c - CENTER, r - CENTER) * CELL / (ReachabilityWalk.SPEED * 0.6);
			double ratio = res[g.idx(c, r)] / exact;
			assertTrue("angle " + i + " ratio " + ratio, ratio > 0.99 && ratio < 1.03);
		}
	}

	@Test
	public void walkDoesNotCrossWater() throws InterruptedException {
		ReachabilityGrid g = flatGrid();
		for (int r = 0; r < SIZE; r++) {
			g.block[g.idx(CENTER + 10, r)] = ReachabilityGrid.BLOCK_WATER;
		}
		LatLon start = new LatLon(g.lat(CENTER + 0.5), g.lon(CENTER + 0.5));
		int behind = g.idx(CENTER + 11, CENTER);
		assertEquals(ReachabilityGrid.NONE, new ReachabilityWalk(g, true, true, 18000).calculate(start, null)[behind], 0);
		assertTrue(new ReachabilityWalk(g, true, false, 18000).calculate(start, null)[behind] < 18000);
	}
}
