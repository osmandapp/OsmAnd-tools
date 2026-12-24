package net.osmand.router;

import java.util.Arrays;

import net.osmand.router.ReachabilityGrid.Heap;

public class ReachabilityGlide {

	public static class GlideParams {
		public double altitude;
		public double ratio;
		public double airspeed;
		public double windSpeed;
		public double windFrom;
		public double margin;

		public double maxDistance(double drop) {
			return Math.max(0, drop) * ratio * (1 + windSpeed / airspeed);
		}
	}

	private static final int DIRS = 4096;
	private static final float CEILING = 20000;
	private static final float UNREACHED = Float.NEGATIVE_INFINITY;

	private final ReachabilityGrid g;
	private final GlideParams p;
	private final float[] lossByDirection = new float[DIRS];
	private final float[] alt;
	private final int[] parent;
	private final boolean[] closed;

	public ReachabilityGlide(ReachabilityGrid g, GlideParams p) {
		this.g = g;
		this.p = p;
		alt = new float[g.size()];
		parent = new int[g.size()];
		closed = new boolean[g.size()];
		double wx = -p.windSpeed * Math.sin(Math.toRadians(p.windFrom));
		double wy = p.windSpeed * Math.cos(Math.toRadians(p.windFrom));
		double sink = p.airspeed / p.ratio;
		for (int i = 0; i < DIRS; i++) {
			double a = i * 2 * Math.PI / DIRS, dx = Math.cos(a), dy = Math.sin(a);
			double along = wx * dx + wy * dy, cross = -wx * dy + wy * dx;
			double s = p.airspeed * p.airspeed - cross * cross;
			double ground = s <= 0 ? 0 : Math.sqrt(s) + along;
			lossByDirection[i] = ground <= 0.1 ? ReachabilityGrid.NONE : (float) (sink / ground);
		}
	}

	private float loss(int from, int to) {
		int dc = to % g.w - from % g.w, dr = to / g.w - from / g.w;
		if (dc == 0 && dr == 0) {
			return 0;
		}
		int k = (int) Math.rint(Math.atan2(dr, dc) / (2 * Math.PI) * DIRS) & (DIRS - 1);
		double m = g.res * (g.scale[from / g.w] + g.scale[to / g.w]) / 2;
		return (float) (Math.sqrt((double) dc * dc + (double) dr * dr) * m * lossByDirection[k]);
	}

	private boolean visible(int from, int to, float end) {
		int c0 = from % g.w, r0 = from / g.w, dc = to % g.w - c0, dr = to / g.w - r0;
		int n = Math.max(Math.abs(dc), Math.abs(dr));
		float a0 = alt[from];
		for (int i = 1; i < n; i++) {
			double t = (double) i / n;
			int k = g.idx((int) Math.floor(c0 + dc * t + 0.5), (int) Math.floor(r0 + dr * t + 0.5));
			if (a0 + (end - a0) * t < g.ele[k] + p.margin) {
				return false;
			}
		}
		return true;
	}

	public float[] calculate(int start, RouteCalculationProgress progress) throws InterruptedException {
		Arrays.fill(alt, UNREACHED);
		Arrays.fill(parent, -1);
		Arrays.fill(closed, false);
		Heap q = new Heap();
		alt[start] = (float) p.altitude;
		parent[start] = start;
		q.add(CEILING - alt[start], start);
		int steps = 0;
		while (!q.isEmpty()) {
			if ((++steps & 0xffff) == 0) {
				ReachabilityGrid.checkCancelled(progress);
			}
			long top = q.poll();
			int s = Heap.value(top);
			if (closed[s] || Heap.key(top) != CEILING - alt[s]) {
				continue;
			}
			if (!visible(parent[s], s, alt[s]) && !takeNeighbourParent(s, q)) {
				continue;
			}
			closed[s] = true;
			int c = s % g.w, r = s / g.w;
			int from = parent[s];
			for (int nr = Math.max(0, r - 1); nr <= Math.min(g.h - 1, r + 1); nr++) {
				for (int nc = Math.max(0, c - 1); nc <= Math.min(g.w - 1, c + 1); nc++) {
					int k = g.idx(nc, nr);
					if (closed[k]) {
						continue;
					}
					float a = alt[from] - loss(from, k);
					if (a > alt[k] && a >= g.ele[k] + p.margin) {
						alt[k] = a;
						parent[k] = from;
						q.add(CEILING - a, k);
					}
				}
			}
		}
		float[] aboveGround = new float[g.size()];
		for (int i = 0; i < aboveGround.length; i++) {
			aboveGround[i] = closed[i] ? alt[i] - g.ele[i] : ReachabilityGrid.NONE;
		}
		return aboveGround;
	}

	private boolean takeNeighbourParent(int s, Heap q) {
		int c = s % g.w, r = s / g.w;
		float best = UNREACHED;
		int bestParent = -1;
		for (int nr = Math.max(0, r - 1); nr <= Math.min(g.h - 1, r + 1); nr++) {
			for (int nc = Math.max(0, c - 1); nc <= Math.min(g.w - 1, c + 1); nc++) {
				int k = g.idx(nc, nr);
				if (k == s || !closed[k]) {
					continue;
				}
				float a = alt[k] - loss(k, s);
				if (a > best) {
					best = a;
					bestParent = k;
				}
			}
		}
		if (bestParent < 0 || best < g.ele[s] + p.margin) {
			alt[s] = UNREACHED;
			parent[s] = -1;
			return false;
		}
		boolean worse = best < alt[s];
		alt[s] = best;
		parent[s] = bestParent;
		if (worse) {
			q.add(CEILING - best, s);
		}
		return !worse;
	}
}
