package net.osmand.server.api.services;

import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;

import javax.imageio.ImageIO;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.data.LatLon;
import net.osmand.data.QuadRect;
import net.osmand.obf.preparation.IndexHeightData;
import net.osmand.router.ReachabilityGlide;
import net.osmand.router.ReachabilityGlide.GlideParams;
import net.osmand.router.ReachabilityGrid;
import net.osmand.router.ReachabilityObstacles;
import net.osmand.router.ReachabilityRoads;
import net.osmand.router.ReachabilityWalk;
import net.osmand.router.RouteCalculationProgress;
import net.osmand.router.RoutePlannerFrontEnd;
import net.osmand.router.RoutingConfiguration;
import net.osmand.router.RoutingConfiguration.RoutingMemoryLimits;
import net.osmand.router.RoutingContext;
import net.osmand.server.api.services.OsmAndMapsService.BinaryMapIndexReaderReference;
import net.osmand.server.api.services.OsmAndMapsService.RouteParameters;

@Service
public class ReachabilityService {

	private static final Log LOGGER = LogFactory.getLog(ReachabilityService.class);

	public static final String ERROR_BUSY = "busy";
	public static final String ERROR_CANCELLED = "cancelled";
	public static final String ERROR_PARAMS = "params";
	public static final String ERROR_NO_ROAD = "no_road";
	public static final String ERROR_NO_HEIGHTS = "no_heights";
	public static final String ERROR_NO_MAPS = "no_maps";
	public static final String ERROR_TOO_LOW = "too_low";

	private static final int MAX_PARALLEL = 2;
	private static final int MAX_CELLS = 1500;
	private static final int MAX_VALUE = 0xffff - 1;
	private static final int NO_VALUE = 0xffff;
	private static final int MEMORY_LIMIT_MB = 1024;
	private static final long ROAD_SEARCH_TIMEOUT = 40_000;
	private static final double WALK_GRID_SPEED = 1.2;
	private static final double WALK_CELL = 13;
	private static final double ROAD_CELL = 25;
	private static final double GLIDE_CELL = 40;
	private static final double MAX_GLIDE_DISTANCE = 120_000;
	private static final int GLIDE_PROBES = 60;
	private static final int WALK_ZOOM = 14;

	public enum Mode {
		WALK, WALK_ROADS, WALK_TERRAIN, DRIVE, GLIDE
	}

	private static class DriveProfile {
		final int maxLimit;
		final double maxSpeed;
		final double searchReserve;

		DriveProfile(int maxLimit, double maxSpeed, double searchReserve) {
			this.maxLimit = maxLimit;
			this.maxSpeed = maxSpeed;
			this.searchReserve = searchReserve;
		}
	}

	private static final String WALK_PROFILE = "pedestrian";
	private static final String DEFAULT_DRIVE_PROFILE = "car";
	private static final int MAX_WALK_LIMIT = 10800;
	private static final Map<String, DriveProfile> DRIVE_PROFILES = Map.of(
			"car", new DriveProfile(3600, 36, 1.35),
			"truck", new DriveProfile(3600, 36, 1.35),
			"motorcycle", new DriveProfile(3600, 36, 1.35),
			"moped", new DriveProfile(5400, 14, 1.35),
			"bicycle", new DriveProfile(5400, 12, 2),
			"horsebackriding", new DriveProfile(10800, 5, 2));

	private static class ReachabilityException extends Exception {
		ReachabilityException(String code) {
			super(code);
		}
	}

	@Autowired
	OsmAndMapsService osmAndMapsService;

	@Value("${osmand.srtm.location}")
	String srtmLocation;

	private final Semaphore running = new Semaphore(MAX_PARALLEL);

	public Map<String, Object> calculate(Mode mode, String routeMode, LatLon start, int limit, GlideParams glide,
			RouteCalculationProgress progress) throws IOException {
		RouteParameters route;
		try {
			String defaultProfile = mode == Mode.DRIVE ? DEFAULT_DRIVE_PROFILE : WALK_PROFILE;
			route = osmAndMapsService.parseRouteParameters(routeMode == null ? defaultProfile : routeMode);
		} catch (IllegalArgumentException e) {
			return error(ERROR_PARAMS);
		}
		if (!valid(mode, route.routeProfile, start, limit, glide)) {
			return error(ERROR_PARAMS);
		}
		if (!running.tryAcquire()) {
			return error(ERROR_BUSY);
		}
		long time = System.currentTimeMillis();
		try {
			Map<String, Object> res = mode == Mode.GLIDE ? glide(start, glide, progress)
					: mode == Mode.DRIVE ? roads(route, start, limit, progress) : walk(mode, route, start, limit, progress);
			res.put("calculationTime", System.currentTimeMillis() - time);
			LOGGER.info(String.format("Reachability %s %s limit %d: %s cells, %.1f km2, %d ms", mode, route.routeProfile, limit, res.get("size"),
					(Double) res.get("area") / 1e6, System.currentTimeMillis() - time));
			return res;
		} catch (ReachabilityException e) {
			return error(e.getMessage());
		} catch (InterruptedException e) {
			return error(ERROR_CANCELLED);
		} finally {
			running.release();
		}
	}

	private static Map<String, Object> error(String code) {
		Map<String, Object> res = new LinkedHashMap<>();
		res.put("error", code);
		return res;
	}

	private static boolean in(double value, double min, double max) {
		return value >= min && value <= max;
	}

	private static boolean valid(Mode mode, String profile, LatLon start, int limit, GlideParams p) {
		if (!in(start.getLatitude(), -80, 80) || !in(start.getLongitude(), -180, 180)) {
			return false;
		}
		if (mode == Mode.DRIVE) {
			DriveProfile drive = DRIVE_PROFILES.get(profile);
			return drive != null && in(limit, 60, drive.maxLimit);
		}
		if (mode != Mode.GLIDE) {
			return WALK_PROFILE.equals(profile) && in(limit, 60, MAX_WALK_LIMIT);
		}
		return in(p.altitude, 0, 9000) && in(p.ratio, 1, 70) && in(p.airspeed, 5, 100) && in(p.windSpeed, 0, 40)
				&& in(p.windFrom, 0, 360) && in(p.margin, 0, 1000);
	}

	private Map<String, Object> glide(LatLon start, GlideParams p, RouteCalculationProgress progress)
			throws InterruptedException, IOException, ReachabilityException {
		IndexHeightData heights = heights();
		double ground = height(heights, start);
		if (p.altitude < ground + p.margin) {
			throw new ReachabilityException(ERROR_TOO_LOW);
		}
		double lowest = ground;
		double radius = Math.min(MAX_GLIDE_DISTANCE, p.maxDistance(p.altitude - p.margin));
		ReachabilityGrid probes = ReachabilityGrid.around(start, radius, 1, GLIDE_PROBES);
		probes.loadHeights(heights, progress);
		for (float e : probes.ele) {
			lowest = Math.min(lowest, e);
		}
		double distance = p.maxDistance(p.altitude - p.margin - lowest);
		ReachabilityGrid g = ReachabilityGrid.around(start, Math.max(1000, Math.min(MAX_GLIDE_DISTANCE, distance * 1.03)),
				GLIDE_CELL, MAX_CELLS);
		g.loadHeights(heights, progress);
		int cell = g.idx((int) g.col(start), (int) g.row(start));
		if (p.altitude < g.ele[cell] + p.margin) {
			throw new ReachabilityException(ERROR_TOO_LOW);
		}
		Map<String, Object> res = result(g, new ReachabilityGlide(g, p).calculate(cell, progress));
		res.put("ground", Math.round(ground));
		return res;
	}

	private Map<String, Object> walk(Mode mode, RouteParameters route, LatLon start, int limit, RouteCalculationProgress progress)
			throws IOException, InterruptedException, ReachabilityException {
		ReachabilityGrid g = ReachabilityGrid.around(start, Math.max(500, limit * WALK_GRID_SPEED), WALK_CELL, MAX_CELLS);
		if (mode != Mode.WALK_ROADS) {
			IndexHeightData heights = heights();
			height(heights, start);
			g.loadHeights(heights, progress);
		}
		boolean terrain = mode == Mode.WALK_TERRAIN;
		ReachabilityWalk walk = new ReachabilityWalk(g, mode != Mode.WALK_ROADS, !terrain, limit);
		if (!terrain) {
			withMaps(g.bbox31(), readers -> {
				new ReachabilityObstacles(g).load(readers, WALK_ZOOM, true, progress);
				walk.addRoads(context(route, start, readers), readers, progress);
				return null;
			});
		}
		return result(g, walk.calculate(start, progress));
	}

	private Map<String, Object> roads(RouteParameters route, LatLon start, int limit, RouteCalculationProgress progress)
			throws IOException, InterruptedException, ReachabilityException {
		DriveProfile drive = DRIVE_PROFILES.get(route.routeProfile);
		QuadRect area = ReachabilityGrid.around(start, limit * drive.maxSpeed, 1, 2).bbox31();
		return withMaps(area, readers -> {
			ReachabilityRoads roads = new ReachabilityRoads(context(route, start, readers), limit, drive.searchReserve,
					ROAD_SEARCH_TIMEOUT);
			if (!roads.search(start, new RoutePlannerFrontEnd(), progress)) {
				throw new ReachabilityException(ERROR_NO_ROAD);
			}
			ReachabilityGrid g = ReachabilityGrid.cover(roads.bbox31(), ReachabilityRoads.ACCESS, ROAD_CELL, MAX_CELLS);
			int zoom = g.res * g.scale[g.h / 2] > 60 ? 11 : 13;
			new ReachabilityObstacles(g).load(readers, zoom, false, progress);
			Map<String, Object> res = result(g, roads.rasterize(g, progress));
			res.put("incomplete", roads.isIncomplete());
			return res;
		});
	}

	private interface MapsAction<T> {
		T run(List<BinaryMapIndexReader> readers) throws IOException, InterruptedException, ReachabilityException;
	}

	private <T> T withMaps(QuadRect box31, MapsAction<T> action)
			throws IOException, InterruptedException, ReachabilityException {
		List<BinaryMapIndexReader> readers = Collections.emptyList();
		try {
			List<BinaryMapIndexReaderReference> refs = osmAndMapsService.getObfReaders(box31, "reachability");
			boolean[] incomplete = new boolean[1];
			readers = osmAndMapsService.getReaders(refs, incomplete);
			if (incomplete[0]) {
				throw new ReachabilityException(ERROR_BUSY);
			}
			if (readers.isEmpty()) {
				throw new ReachabilityException(ERROR_NO_MAPS);
			}
			return action.run(readers);
		} finally {
			osmAndMapsService.unlockReaders(readers);
		}
	}

	private RoutingContext context(RouteParameters route, LatLon start, List<BinaryMapIndexReader> readers) {
		RoutingConfiguration config = RoutingConfiguration.getDefault().build(route.routeProfile,
				new RoutingMemoryLimits(MEMORY_LIMIT_MB, MEMORY_LIMIT_MB), route.routeParams);
		if (!route.noConditionals) {
			config.routeCalculationTime = OsmAndMapsService.getLocalTimeMillisByLatLon(start.getLatitude(), start.getLongitude());
		}
		return new RoutePlannerFrontEnd().buildRoutingContext(config, null, readers.toArray(new BinaryMapIndexReader[0]));
	}

	private IndexHeightData heights() throws ReachabilityException {
		File folder = srtmLocation == null || srtmLocation.isEmpty() ? null : new File(srtmLocation);
		if (folder == null || !folder.exists()) {
			throw new ReachabilityException(ERROR_NO_HEIGHTS);
		}
		IndexHeightData heights = new IndexHeightData();
		heights.setSrtmData(folder.getAbsolutePath(), folder);
		return heights;
	}

	private static double height(IndexHeightData heights, LatLon l) throws ReachabilityException {
		double h = heights.getPointHeight(l.getLatitude(), l.getLongitude());
		if (h == IndexHeightData.INEXISTENT_HEIGHT) {
			throw new ReachabilityException(ERROR_NO_HEIGHTS);
		}
		return h;
	}

	private static Map<String, Object> result(ReachabilityGrid g, float[] values) throws IOException {
		int left = g.w, right = -1, top = g.h, bottom = -1;
		double area = 0;
		for (int r = 0; r < g.h; r++) {
			for (int c = 0; c < g.w; c++) {
				if (values[g.idx(c, r)] != ReachabilityGrid.NONE) {
					left = Math.min(left, c);
					right = Math.max(right, c);
					top = Math.min(top, r);
					bottom = Math.max(bottom, r);
					area += g.cellArea(r);
				}
			}
		}
		if (right < 0) {
			left = top = right = bottom = 0;
		}
		BufferedImage image = new BufferedImage(right - left + 1, bottom - top + 1, BufferedImage.TYPE_INT_RGB);
		for (int r = top; r <= bottom; r++) {
			for (int c = left; c <= right; c++) {
				float v = values[g.idx(c, r)];
				int value = v == ReachabilityGrid.NONE ? NO_VALUE : Math.max(0, Math.min(MAX_VALUE, Math.round(v)));
				image.setRGB(c - left, r - top, value << 8);
			}
		}
		ByteArrayOutputStream png = new ByteArrayOutputStream();
		ImageIO.write(image, "png", png);
		Map<String, Object> res = new LinkedHashMap<>();
		res.put("image", "data:image/png;base64," + Base64.getEncoder().encodeToString(png.toByteArray()));
		res.put("bounds", new double[][] {{g.lat(bottom + 1), g.lon(left)}, {g.lat(top), g.lon(right + 1)}});
		res.put("size", image.getWidth() + "x" + image.getHeight());
		res.put("area", area);
		res.put("clipped", left == 0 || top == 0 || right == g.w - 1 || bottom == g.h - 1);
		return res;
	}
}
