package net.osmand.router;

import java.io.File;

import net.osmand.data.LatLon;
import net.osmand.data.QuadRect;
import net.osmand.obf.preparation.IndexHeightData;
import net.osmand.util.MapUtils;

public class ReachabilityGrid {

	public static final float NONE = Float.POSITIVE_INFINITY;
	public static final int BLOCK_WATER = 1;
	public static final int BLOCK_WAY = 2;

	private static final double EARTH = 6378137.0;
	private static final double HALF = Math.PI * EARTH;
	private static final double TILES_31 = 1L << 31;

	public final double x0;
	public final double y0;
	public final double res;
	public final int w;
	public final int h;
	public final float[] ele;
	public final byte[] block;
	public final double[] scale;

	public ReachabilityGrid(double x0, double y0, double res, int w, int h) {
		this.x0 = x0;
		this.y0 = y0;
		this.res = res;
		this.w = w;
		this.h = h;
		ele = new float[w * h];
		block = new byte[w * h];
		scale = new double[h];
		for (int r = 0; r < h; r++) {
			scale[r] = 1 / Math.cosh((y0 - (r + 0.5) * res) / EARTH);
		}
	}

	public static ReachabilityGrid around(LatLon center, double radius, double minCell, int maxCells) {
		double k = Math.cos(Math.toRadians(center.getLatitude()));
		double cell = Math.max(minCell, 2 * radius / maxCells);
		int half = (int) Math.ceil(radius / cell);
		double res = cell / k;
		double cx = center.getLongitude() / 180 * HALF;
		double cy = EARTH * Math.log(Math.tan(Math.PI / 4 + Math.toRadians(center.getLatitude()) / 2));
		return new ReachabilityGrid(cx - half * res, cy + half * res, res, 2 * half, 2 * half);
	}

	public static ReachabilityGrid cover(QuadRect box31, double margin, double minCell, int maxCells) {
		double x0 = metersX(box31.left), x1 = metersX(box31.right);
		double y0 = metersY(box31.top), y1 = metersY(box31.bottom);
		double k = 1 / Math.cosh((y0 + y1) / 2 / EARTH);
		double m = margin / k;
		double span = Math.max(x1 - x0, y0 - y1) + 2 * m;
		double res = Math.max(minCell / k, span / maxCells);
		int w = (int) Math.ceil((x1 - x0 + 2 * m) / res);
		int h = (int) Math.ceil((y0 - y1 + 2 * m) / res);
		return new ReachabilityGrid(x0 - m, y0 + m, res, w, h);
	}

	private static double metersX(double x31) {
		return x31 / TILES_31 * 2 * HALF - HALF;
	}

	private static double metersY(double y31) {
		return HALF - y31 / TILES_31 * 2 * HALF;
	}

	public int size() {
		return w * h;
	}

	public int idx(int c, int r) {
		return r * w + c;
	}

	public boolean in(int c, int r) {
		return c >= 0 && r >= 0 && c < w && r < h;
	}

	public double col31(double x31) {
		return (metersX(x31) - x0) / res;
	}

	public double row31(double y31) {
		return (y0 - metersY(y31)) / res;
	}

	public double col(LatLon l) {
		return (l.getLongitude() / 180 * HALF - x0) / res;
	}

	public double row(LatLon l) {
		return (y0 - EARTH * Math.log(Math.tan(Math.PI / 4 + Math.toRadians(l.getLatitude()) / 2))) / res;
	}

	public double lon(double col) {
		return (x0 + col * res) / HALF * 180;
	}

	public double lat(double row) {
		return Math.toDegrees(2 * Math.atan(Math.exp((y0 - row * res) / EARTH)) - Math.PI / 2);
	}

	public double cellArea(int row) {
		double m = res * scale[row];
		return m * m;
	}

	public QuadRect bbox31() {
		return new QuadRect(MapUtils.get31TileNumberX(lon(0)), MapUtils.get31TileNumberY(lat(0)),
				MapUtils.get31TileNumberX(lon(w)), MapUtils.get31TileNumberY(lat(h)));
	}

	public boolean loadHeights(IndexHeightData heights, RouteCalculationProgress progress) throws InterruptedException {
		boolean found = false;
		File[] missing = new File[1];
		for (int r = 0; r < h; r++) {
			checkCancelled(progress);
			double lat = lat(r + 0.5);
			for (int c = 0; c < w; c++) {
				double e = heights.getPointHeight(lat, lon(c + 0.5), missing);
				if (e != IndexHeightData.INEXISTENT_HEIGHT && e > -1000) {
					ele[idx(c, r)] = (float) e;
					found = true;
				}
			}
		}
		return found;
	}

	static void checkCancelled(RouteCalculationProgress progress) throws InterruptedException {
		if (progress != null && progress.isCancelled) {
			throw new InterruptedException("Reachability interrupted");
		}
	}

	static class Heap {
		private long[] items = new long[1 << 12];
		private int size;

		boolean isEmpty() {
			return size == 0;
		}

		void add(float key, int value) {
			if (size == items.length) {
				items = java.util.Arrays.copyOf(items, size * 2);
			}
			long item = ((long) Float.floatToRawIntBits(key) << 32) | value;
			int i = size++;
			while (i > 0) {
				int p = (i - 1) >> 1;
				if (items[p] <= item) {
					break;
				}
				items[i] = items[p];
				i = p;
			}
			items[i] = item;
		}

		long poll() {
			long top = items[0];
			long last = items[--size];
			int i = 0;
			while (true) {
				int k = 2 * i + 1;
				if (k >= size) {
					break;
				}
				if (k + 1 < size && items[k + 1] < items[k]) {
					k++;
				}
				if (items[k] >= last) {
					break;
				}
				items[i] = items[k];
				i = k;
			}
			items[i] = last;
			return top;
		}

		static float key(long item) {
			return Float.intBitsToFloat((int) (item >>> 32));
		}

		static int value(long item) {
			return (int) item;
		}
	}
}
