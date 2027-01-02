
package net.osmand.server.controllers.pub;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import jakarta.servlet.http.HttpSession;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.multipart.MultipartFile;

import com.google.gson.Gson;

import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.GeocodingUtilities.GeocodingResult;
import net.osmand.data.LatLon;
import net.osmand.data.LatLonEle;
import net.osmand.data.QuadRect;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxUtilities;
import okio.Buffer;
import okio.Source;
import net.osmand.router.GeneralRouter;
import net.osmand.router.ReachabilityGlide.GlideParams;
import net.osmand.router.GeneralRouter.RoutingParameterType;
import net.osmand.router.RouteCalculationProgress;
import net.osmand.router.RouteSegmentResult;
import net.osmand.router.RoutingConfiguration;
import net.osmand.router.sea.BasemapLandTiles;
import net.osmand.router.sea.BoatRoutePlanner;
import net.osmand.router.sea.BoatRoutePlanner.BoatRoute;
import net.osmand.router.sea.SeaObstacles;
import net.osmand.server.api.services.OsmAndMapsService;
import net.osmand.server.api.services.OsmAndMapsService.BinaryMapIndexReaderReference;
import net.osmand.server.api.services.OsmAndMapsService.RoutingServerConfigEntry;
import net.osmand.server.api.services.ReachabilityService;
import net.osmand.server.api.services.RoutingService;
import net.osmand.server.controllers.pub.GeojsonClasses.Feature;
import net.osmand.server.controllers.pub.GeojsonClasses.FeatureCollection;
import net.osmand.server.controllers.pub.GeojsonClasses.Geometry;
import net.osmand.server.utils.GpxJson;
import net.osmand.server.utils.WebGpxParser;
import net.osmand.util.Algorithms;
import net.osmand.util.MapUtils;

@Controller
@RequestMapping("/routing")
public class RoutingController {
	public static final String MSG_LONG_DIST = "Sorry, in our beta mode max routing distance is limited to ";
	/** each alternative costs a detailed expansion, and no client asks for more than a couple */
	private static final int MAX_ALTERNATIVES = 2;
	protected static final Log LOGGER = LogFactory.getLog(RoutingController.class);

	@Autowired
	OsmAndMapsService osmAndMapsService;

	@Autowired
	RoutingService routingService;

	@Autowired
	ReachabilityService reachabilityService;

	@Autowired
	UserSessionResources session;

	Gson gson = new Gson();

	Gson gsonWithNans = GpxJson.createWithNans();

	private static final CacheControl ROUTING_MODES_HTTP_CACHE =
			CacheControl.maxAge(7, TimeUnit.DAYS).cachePublic();

	private volatile String routingModesJsonCache;
	private final Object routingModesJsonLock = new Object();

	public static class RoutingMode {
		public String key;
		public String name;
		public Map<String, RoutingParameter> params = new LinkedHashMap<>();

		public RoutingMode(String key) {
			this.key = key;
			name = Algorithms.capitalizeFirstLetter(key).replace('_', ' ');
		}
	}

	public static class RoutingParameter {
		public String key;
		public String label;
		public String description;
		public String type;
		public String section;
		public String group;
		public Object value;
		public String[] valueDescriptions;
		public Object[] values;

		public RoutingParameter(String key, String section, String name, boolean defValue) {
			this.key = key;
			this.label = name;
			this.description = name;
			this.type = "boolean";
			this.section = section;
			this.value = defValue;
		}

		public RoutingParameter(String key,  String name, String description, String group, String type) {
			this.key = key;
			this.label = name;
			this.description = description;
			this.type = type;
			this.group = group;
		}

		public void fillSelectList(String section, Map<String, String> list) {
			this.section = section;
			this.values = new String[list.size()];
			this.valueDescriptions = new String[list.size()];
			int i = 0;
			for (String key : list.keySet()) {
				if (i == 0) {
					this.value = key; // default
				}
				this.values[i] = key;
				this.valueDescriptions[i] = list.get(key);
				i++;
			}
		}
	}

	@RequestMapping(path = "/routing-modes", produces = {MediaType.APPLICATION_JSON_VALUE})
	public ResponseEntity<String> routingParams() {
		String json = routingModesJsonCache;
		if (json != null) {
			return ResponseEntity.ok()
					.cacheControl(ROUTING_MODES_HTTP_CACHE)
					.body(json);
		}
		synchronized (routingModesJsonLock) {
			json = routingModesJsonCache;
			if (json != null) {
				return ResponseEntity.ok()
						.cacheControl(ROUTING_MODES_HTTP_CACHE)
						.body(json);
			}
			json = computeRoutingModesJson();
			routingModesJsonCache = json;
			return ResponseEntity.ok()
					.cacheControl(ROUTING_MODES_HTTP_CACHE)
					.body(json);
		}
	}

	private String computeRoutingModesJson() {
		Map<String, RoutingMode> routers = new LinkedHashMap<>();

		final String routingSection = "Routing (devel)";
		final String approximationSection = "Approximation (devel)";

		RoutingParameter noConditionals = new RoutingParameter("noconditionals", routingSection, "Ignore *:conditional tags", false);
		RoutingParameter sepMaps = new RoutingParameter("noglobalfile", routingSection, "Use separate OBF maps", false);

		RoutingParameter selectRoutingTypeCar = new RoutingParameter("routing", "Routing type",
				"Algorithm and library for routing", null, RoutingParameterType.SYMBOLIC.name().toLowerCase());
		RoutingParameter selectRoutingTypeAll = new RoutingParameter("routing", "Routing type",
				"Algorithm and library for routing", null, RoutingParameterType.SYMBOLIC.name().toLowerCase());
		selectRoutingTypeCar.fillSelectList(routingSection, OsmAndMapsService.ServerRoutingTypes.getSelectList(true));
		selectRoutingTypeAll.fillSelectList(routingSection, OsmAndMapsService.ServerRoutingTypes.getSelectList(false));

		RoutingParameter selectApproximationType = new RoutingParameter("approximation", "GPX approximation type",
				"Algorithm and library for approximation", null, RoutingParameterType.SYMBOLIC.name().toLowerCase());
		selectApproximationType.fillSelectList(approximationSection, OsmAndMapsService.ServerApproximationTypes.getSelectList());

		RoutingParameter gpxTimestampsDisabled = new RoutingParameter("gpxtimestamps",
				approximationSection, "Use GPX timestamps", false);
		RoutingParameter gpxTimestampsEnabled = new RoutingParameter("gpxtimestamps",
				approximationSection, "Use external timestamps", true); // rescuetrack only

		RoutingParameter minPointApproximation = new RoutingParameter("minPointApproximation", "minPointApproximation (m)",
				"ctx.config.minPointApproximation", null, RoutingParameterType.SYMBOLIC.name().toLowerCase());
		List <String> values = new ArrayList<>();
		for (int n = 0; n <= 100; n += 5) {
			values.add(String.valueOf(n));
		}
		minPointApproximation.section = approximationSection;
		minPointApproximation.values = values.toArray(new String[0]);
		minPointApproximation.valueDescriptions = values.toArray(new String[0]);
		int defaultMinPointApproximation = (int) new RoutingConfiguration().minPointApproximation;
		minPointApproximation.value = String.valueOf(defaultMinPointApproximation); // do not consider xml for the web

		RoutingParameter shortWay = new RoutingParameter("short_way", null, "Short way", false);
		// internal profiles (build-in routers)
		for (Map.Entry<String, GeneralRouter> e : RoutingConfiguration.getDefault().getAllRouters().entrySet()) {
			if (!e.getKey().equals("geocoding") && !e.getKey().equals("public_transport")) {
				RoutingMode rm;
				String derivedProfiles = e.getValue().getAttribute("derivedProfiles");
				RoutingParameter routingTypes = derivedProfiles != null && "car".equals(e.getKey())
						? selectRoutingTypeCar : selectRoutingTypeAll;
				List<RoutingController.RoutingParameter> passParams = new ArrayList<>(Arrays.asList(routingTypes,
						noConditionals, sepMaps, selectApproximationType, minPointApproximation, gpxTimestampsDisabled));
				if (derivedProfiles != null) {
					String[] derivedProfilesList = derivedProfiles.split(",");
					for (String profile : derivedProfilesList) {
						rm = new RoutingMode("default".equals(profile) ? e.getKey() : profile);
						routers.put(rm.key, rm);
						routingService.fillRoutingModeParams(passParams, shortWay, e, rm);
					}
				} else {
					rm = new RoutingMode(e.getKey());
					routers.put(rm.key, rm);
					routingService.fillRoutingModeParams(passParams, shortWay, e, rm);
				}
			}
		}
		// external profiles (see osmand-server-boot.conf RUN_ARGS --osmand.routing.config)
		for (RoutingServerConfigEntry rs : osmAndMapsService.getRoutingConfig().config.values()) {
			RoutingMode rm = new RoutingMode(rs.name);

			// reuse previously filled params using profile as key
			if (rs.profile != null && routers.get(rs.profile) != null) {
				routers.get(rs.profile).params.forEach((key, val) -> {
							if ("gpxtimestamps".equals(key) && rs.name.startsWith("rescuetrack")) {
								rm.params.put(key, gpxTimestampsEnabled);
							} else {
								rm.params.put(key, val);
							}
						}
				);
			}

			routers.put(rm.key, rm);
		}
		return gson.toJson(routers);
	}

	@PostMapping(path = {"/gpx-approximate"}, produces = "application/json")
	public ResponseEntity<String> uploadGpx(@RequestPart(name = "file") @Valid @NotNull @NotEmpty MultipartFile file,
	                                        @RequestParam(defaultValue = "car") String routeMode) throws IOException {
		GpxFile gpxFile;
		try (InputStream is = file.getInputStream(); Source source = new Buffer().readFrom(is)) {
			gpxFile = GpxUtilities.INSTANCE.loadGpxFile(source);
		}
		if (gpxFile.getError() != null) {
			return ResponseEntity.badRequest().body("Error reading gpx!");
		} else {
			gpxFile.setPath(file.getOriginalFilename());
			List<LatLon> resList = new ArrayList<>();
			List<Feature> features = new ArrayList<>();
			Map<String, Object> props = new TreeMap<>();
			try {
				List<RouteSegmentResult> res = osmAndMapsService.gpxApproximation(routeMode, props, gpxFile);
				routingService.convertResults(resList, features, res);
			} catch (IOException | InterruptedException | RuntimeException e) {
				LOGGER.error(e.getMessage(), e);
			}
			Feature route = new Feature(Geometry.lineString(resList));
			features.add(0, route);
			route.properties = props;
			return ResponseEntity.ok(gson.toJson(new FeatureCollection(features.toArray(new Feature[features.size()]))));
		}
	}

	@RequestMapping(path = "/geocoding", produces = {MediaType.APPLICATION_JSON_VALUE})
	public ResponseEntity<String> geocoding(@RequestParam double lat, @RequestParam double lon) throws IOException, InterruptedException {
		if (!osmAndMapsService.validateAndInitConfig()) {
			return osmAndMapsService.errorConfig();
		}
		try {
			List<GeocodingResult> lst = osmAndMapsService.geocoding(lat, lon);
			List<Feature> features = new ArrayList<>();
			int i = 0;
			for (GeocodingResult rr : lst) {
				i++;
				features.add(new Feature(Geometry.point(rr.getLocation())).prop("index", i).prop("description",
						i + ". " + rr.toString()));
			}
			return ResponseEntity.ok(gson.toJson(new FeatureCollection(features.toArray(new Feature[features.size()]))));
		} catch (IOException | InterruptedException | RuntimeException e) {
			LOGGER.error(e.getMessage(), e);
			throw e;
		}
	}

	@RequestMapping(path = "/reachability", produces = {MediaType.APPLICATION_JSON_VALUE})
	public ResponseEntity<?> reachability(HttpSession session, @RequestParam double lat, @RequestParam double lon,
	                                      @RequestParam ReachabilityService.Mode mode,
	                                      @RequestParam(required = false) String routeMode,
	                                      @RequestParam(defaultValue = "1800") int limit,
	                                      @RequestParam(defaultValue = "0") double altitude,
	                                      @RequestParam(defaultValue = "9") double ratio,
	                                      @RequestParam(defaultValue = "33") double airspeed,
	                                      @RequestParam(defaultValue = "0") double windSpeed,
	                                      @RequestParam(defaultValue = "0") double windFrom,
	                                      @RequestParam(defaultValue = "100") double margin)
			throws IOException {
		if (!osmAndMapsService.validateAndInitConfig()) {
			return osmAndMapsService.errorConfig();
		}
		GlideParams glide = new GlideParams();
		glide.altitude = altitude;
		glide.ratio = ratio;
		glide.airspeed = airspeed;
		glide.windSpeed = windSpeed;
		glide.windFrom = windFrom;
		glide.margin = margin;
		return ResponseEntity.ok(gson.toJson(reachabilityService.calculate(mode, routeMode, new LatLon(lat, lon), limit, glide,
				this.session.getRoutingProgress(session))));
	}

	@RequestMapping(path = "/route", produces = {MediaType.APPLICATION_JSON_VALUE})
	public ResponseEntity<String> routing(HttpSession session,
			@RequestParam String[] points, @RequestParam(defaultValue = "car") String routeMode,
	                                 @RequestParam(required = false) String[] avoidRoads,
	                                 @RequestParam(defaultValue = "production") String limits,
	                                 @RequestParam(defaultValue = "0") int alternatives) throws IOException {
		// client controlled, and every alternative costs a detailed expansion on the server
		final int altCount = Math.min(Math.max(alternatives, 0), MAX_ALTERNATIVES);
		RouteCalculationProgress progress = this.session.getRoutingProgress(session);
		final int hhOnlyLimit = osmAndMapsService.getRoutingConfig().hhOnlyLimit;
		List<LatLon> list = new ArrayList<>();
		double lat = 0;
		int k = 0;
		boolean disableOldRouting = false;
		LatLon prev = null;
		for (String point : points) {
			String[] sl = point.split(",");
			for (String p : sl) {
				double vl = Double.parseDouble(p);
				if (k++ % 2 == 0) {
					lat = vl;
				} else {
					LatLon pnt = new LatLon(lat, vl);
					if (!list.isEmpty()) {
						// boats have no HH data, so the plain router is the only one they can use at any distance
						disableOldRouting = !isBoat(routeMode) && (disableOldRouting || MapUtils.getDistance(prev, pnt) > hhOnlyLimit * 1000);
					}
					list.add(pnt);
					prev = pnt;
				}
			}
		}
		List<LatLonEle> resListElevation = new ArrayList<>();
		List<Feature> features = new ArrayList<>();
		List<Feature> alternativeFeatures = new ArrayList<>();
		Map<String, Object> props = new TreeMap<>();
		// boat: per leg the water network joined to the requested points, or open water instead (see BoatRoutePlanner)
		List<BoatRoute> boatLegs = null;
		if (list.size() >= 2) {
			try {
				List<List<RouteSegmentResult>> altRoutes = new ArrayList<>();
				List<RouteSegmentResult> res;
				if (isBoat(routeMode)) {
					// the water network and open water together (BoatRoutePlanner); the basemap tells land from sea
					// far from any shore and is locked once for the whole route
					BinaryMapIndexReaderReference baseRef = osmAndMapsService.getBaseMap();
					List<BinaryMapIndexReader> base = baseRef == null ? Collections.emptyList()
							: osmAndMapsService.getReaders(Collections.singletonList(baseRef), null);
					try {
						boatLegs = osmAndMapsService.boatRouting(routeMode, props, list,
								shores(base.isEmpty() ? null : base.get(0)), progress);
					} finally {
						osmAndMapsService.unlockReaders(base);
					}
					res = null;
					resListElevation = boatLine(boatLegs, list, features, props);
				} else {
					res = osmAndMapsService.routing(disableOldRouting, routeMode, props, list.get(0),
							list.get(list.size() - 1), list.subList(1, list.size() - 1),
							avoidRoads == null ? Collections.emptyList() : Arrays.asList(avoidRoads), progress,
							altCount, altRoutes);
					alternativeFeatures = routingService.buildAlternativeFeatures(altRoutes);
				}
				if (res != null) {
					resListElevation = routingService.getElevationsBySegments(resListElevation, features, res);
				}
				if (!resListElevation.isEmpty()) {
					routingService.interpolateEmptyElevationSegments(resListElevation);
					List<Double> eleDiff = routingService.calculateElevationDiffs(resListElevation);
					if (!eleDiff.isEmpty() && !Double.isNaN(eleDiff.get(0)) && !Double.isNaN(eleDiff.get(1))) {
						props.put("diffElevationUp", eleDiff.get(0));
						props.put("diffElevationDown", eleDiff.get(1));
					}
				}
			} catch (IOException | InterruptedException | RuntimeException e) {
				LOGGER.error(e.getMessage(), e);
			}
		}

		float dist = 0;
		boolean reportLimitError = false;
		List<LatLon> resListFallbackLine = new ArrayList<>();
		if (resListElevation.isEmpty()) {
			reportLimitError = true;
			resListFallbackLine = new ArrayList<>(list);
			routingService.calculateStraightLine(resListFallbackLine);
			for (int i = 1; i < resListFallbackLine.size(); i++) {
				dist += MapUtils.getDistance(resListFallbackLine.get(i - 1), resListFallbackLine.get(i));
			}
			props.put("distance", dist);
		}

		Feature route = resListElevation.isEmpty() ?
				new Feature(Geometry.lineString(resListFallbackLine)) :
				new Feature(Geometry.lineStringElevation(resListElevation));
		route.properties = props;
		features.add(0, route);
		// alternatives go last so that the main route stays the first feature
		features.addAll(alternativeFeatures);

		if (reportLimitError && dist >= hhOnlyLimit * 1000 && !isBoat(routeMode)) {
			return ResponseEntity.ok(gson.toJson(Map.of("features", new FeatureCollection(features.toArray(new Feature[features.size()])), "msg",
					MSG_LONG_DIST + hhOnlyLimit + " km.")));
		} else {
			return ResponseEntity.ok(gson.toJson(new FeatureCollection(features.toArray(new Feature[features.size()]))));
		}
	}


	/**
	 * The line of a boat route through all its legs: network segments (with their turns in features), open water
	 * joining them to the points, and a straight line for a leg with no route. Empty when no leg has a route. Sets
	 * the overall distance and time of the whole route and the decision of every leg.
	 */
	private List<LatLonEle> boatLine(List<BoatRoute> legs, List<LatLon> points, List<Feature> features,
			Map<String, Object> props) {
		List<LatLonEle> line = new ArrayList<>();
		List<Object> decisions = new ArrayList<>();
		double distance = 0, time = 0;
		boolean any = false;
		for (int i = 0; i < legs.size(); i++) {
			BoatRoute leg = legs.get(i);
			decisions.add(leg.decision);
			List<LatLonEle> legLine = new ArrayList<>();
			if (leg.network != null) {
				appendLatLons(legLine, leg.startJoin);
				appendLatLons(legLine, leg.startConnector);
				routingService.getElevationsBySegments(legLine, features, leg.network);
				appendLatLons(legLine, leg.endConnector);
				appendLatLons(legLine, leg.endJoin);
			} else if (leg.openWater != null) {
				appendLatLons(legLine, leg.openWater);
			} else {
				appendLatLons(legLine, Arrays.asList(points.get(i), points.get(i + 1)));
				distance += MapUtils.getDistance(points.get(i), points.get(i + 1));
			}
			any |= leg.network != null || leg.openWater != null;
			distance += leg.getDistance();
			time += leg.getTime();
			// neighbouring legs share their point
			line.addAll(line.isEmpty() ? legLine : legLine.subList(1, legLine.size()));
		}
		props.put("boatDecision", legs.size() == 1 ? decisions.get(0) : decisions);
		if (!any) {
			props.remove("overall");
			return new ArrayList<>();
		}
		@SuppressWarnings("unchecked")
		Map<String, Object> overall = props.get("overall") instanceof Map ? (Map<String, Object>) props.get("overall")
				: new TreeMap<>();
		overall.put("distance", distance);
		overall.put("time", time);
		props.put("overall", overall);
		return line;
	}

	private static void appendLatLons(List<LatLonEle> line, List<LatLon> points) {
		if (points == null) {
			return;
		}
		for (LatLon p : points) {
			// connectors start or end at a network point already in the line
			if (!line.isEmpty() && MapUtils.getDistance(line.get(line.size() - 1).getLatitude(),
					line.get(line.size() - 1).getLongitude(), p.getLatitude(), p.getLongitude()) < 1) {
				continue;
			}
			line.add(new LatLonEle(p.getLatitude(), p.getLongitude()));
		}
	}

	private static boolean isBoat(String routeMode) {
		return routeMode != null && routeMode.startsWith("boat");
	}

	/**
	 * Coastline of a corridor from the server's maps, for BoatRoutePlanner (OsmAnd-Issues #3170). The basemap, locked
	 * by the caller, adds generalized coastline offshore or where no detailed map is loaded, and its land tiles.
	 */
	private BoatRoutePlanner.ShoreProvider shores(BinaryMapIndexReader basemap) {
		BasemapLandTiles landTiles = basemap == null ? null : new BasemapLandTiles(basemap);
		return (minLat, minLon, maxLat, maxLon, offshore) -> {
			QuadRect rect = new QuadRect(MapUtils.get31TileNumberX(minLon), MapUtils.get31TileNumberY(maxLat),
					MapUtils.get31TileNumberX(maxLon), MapUtils.get31TileNumberY(minLat));
			List<BinaryMapIndexReader> readers = null;
			try {
				readers = osmAndMapsService.getReaders(osmAndMapsService.getObfReaders(rect, "sea routing"), null);
				List<BinaryMapIndexReader> use = new ArrayList<>(readers);
				// generalized world coastline would close the narrow channels a detailed map keeps open, so only
				// offshore - or when no detailed map is there and it is better than nothing
				boolean withBasemap = basemap != null && (offshore || use.isEmpty());
				if (withBasemap) {
					use.add(basemap);
				}
				int zoom = offshore ? 9 : withBasemap ? 11 : 12;
				SeaObstacles obstacles = SeaObstacles.readShores(use, minLat, minLon, maxLat, maxLon, zoom);
				obstacles.setFarFromShore(landTiles);
				return obstacles;
			} finally {
				if (readers != null) {
					osmAndMapsService.unlockReaders(readers);
				}
			}
		};
	}

	@PostMapping(path = {"/update-route-between-points"}, produces = "application/json")
	@ResponseBody
	public ResponseEntity<String> updateRouteBetweenPoints(HttpSession session, @RequestParam String start,
			@RequestParam String end, @RequestParam String routeMode, @RequestParam boolean hasRouting,
			@RequestParam(defaultValue = "production") String limits) throws IOException, InterruptedException {

		final int hhOnlyLimit = osmAndMapsService.getRoutingConfig().hhOnlyLimit;
		LatLon startPoint = gson.fromJson(start, LatLon.class);
		LatLon endPoint = gson.fromJson(end, LatLon.class);
		boolean disableOldRouting = !isBoat(routeMode) && MapUtils.getDistance(startPoint, endPoint) > hhOnlyLimit * 1000;
		RouteCalculationProgress progress = this.session.getRoutingProgress(session);
		RoutingService.RouteResult routeResult =
				routingService.updateRouteBetweenPoints(startPoint, endPoint, routeMode, hasRouting, disableOldRouting, progress);
		if (routeResult.points.size() <= 2 && disableOldRouting) { // report limit error
			return ResponseEntity.ok(gsonWithNans.toJson(Map.of("points", routeResult.points, "routeTypes", routeResult.routeTypes, "msg",
					MSG_LONG_DIST + hhOnlyLimit + " km.")));
		} else {
			return ResponseEntity.ok(gsonWithNans.toJson(Map.of("points", routeResult.points, "routeTypes", routeResult.routeTypes)));
		}
	}

	@PostMapping(path = {"/get-route"}, produces = "application/json")
	@ResponseBody
	public ResponseEntity<String> getRoute(@RequestBody List<WebGpxParser.Point> points) throws IOException, InterruptedException {
		List<WebGpxParser.Point> res = routingService.getRoute(points);
		return ResponseEntity.ok(gsonWithNans.toJson(Map.of("points", res)));
	}

	@PostMapping(path = {"/approximate"}, produces = "application/json")
	@ResponseBody
	public ResponseEntity<String> approximateRoute(@RequestBody List<WebGpxParser.Point> points, @RequestParam String routeMode) throws IOException, InterruptedException {
		List<WebGpxParser.Point> res = routingService.approximateRoute(points, routeMode);
		return ResponseEntity.ok(gsonWithNans.toJson(Map.of("points", res)));
	}
}
