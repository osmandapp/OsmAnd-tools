package net.osmand.util;

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.RandomAccessFile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;

import org.locationtech.jts.algorithm.locate.IndexedPointInAreaLocator;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.index.strtree.STRtree;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;
import org.locationtech.jts.operation.overlayng.UnaryUnionNG;
import org.locationtech.jts.operation.polygonize.Polygonizer;
import org.locationtech.jts.simplify.TopologyPreservingSimplifier;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.stream.JsonReader;

import net.osmand.MainUtilities;
import net.osmand.ResultMatcher;
import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapIndexReader.MapIndex;
import net.osmand.binary.BinaryMapIndexReader.SearchPoiTypeFilter;
import net.osmand.binary.BinaryMapIndexReader.TagValuePair;
import net.osmand.data.Amenity;
import net.osmand.data.LatLon;
import net.osmand.map.OsmandRegions;
import net.osmand.osm.PoiCategory;

/**
 * Time zones for regions.ocbf, computed by CountryOcbfGeneration from a timezone-boundary-builder release: a
 * region_timezone value per region and small time zone polygons for the parts of regions where that value is wrong.
 * <ol>
 * <li>Zones of the release, simplified to {@link #SIMPLIFY_METRES}.</li>
 * <li>Every region gets the zone of the largest area of the part where the lookup picks it (deepest region first,
 * then the smallest, as OsmandRegions.getTimezones does).</li>
 * <li>The other zones inside that part become polygons: zone ∩ bbox or convex hull of the piece, whichever has fewer
 * points. Pieces thinner than {@link #MIN_WIDTH_METRES} are dropped unless a basemap city or town is inside.</li>
 * <li>At every World_basemap_2 city/town whose answer would still differ from the unsimplified zone, a piece of the
 * unsimplified zone (±{@link #FIX_RADIUS_METRES}) is added.</li>
 * </ol>
 * Overlaps that exist in the unsimplified data (disputed areas) are kept in both zones; the lookup returns both.
 * The result is cached per release in {@code <cache>/<release>/}: {@code region-timezones.txt} and
 * {@code polygons/*.poly}.
 */
public class TimezoneRegionsGenerator {

	public static final String DEFAULT_RELEASE = "2026f";
	public static final String BASEMAP = "World_basemap_2.obf";
	private static final String BASEMAP_URL = "https://download.osmand.net/download?standard=yes&file=" + BASEMAP
			+ ".zip";
	private static final String RELEASE_URL =
			"https://github.com/evansiroky/timezone-boundary-builder/releases/download/%s/timezones.geojson.zip";
	private static final String REGION_TIMEZONES = "region-timezones.txt";
	private static final String POLYGONS = "polygons";
	private static final String TEST_DATA = "resources/test-resources/tz/";

	private static final double SIMPLIFY_METRES = 1500;
	private static final double MIN_WIDTH_METRES = 3000;
	private static final double FIX_RADIUS_METRES = 2000;
	private static final double DISPUTED_KM2 = 1000;

	private static final double METRES_PER_DEGREE = Math.PI * 6371000 / 180;
	private static final GeometryFactory GF = new GeometryFactory();
	private static final PrecisionModel GRID = new PrecisionModel(1e7);
	private static final String TZ_KIND = "timezone"; // osmand_region=timezone, OsmandRegions.TIMEZONE_TYPE

	private final File cache;
	private final String release;

	private final STRtree rawIndex = new STRtree();
	private final Map<String, Geometry> zones = new TreeMap<>();
	private final STRtree zoneIndex = new STRtree();
	private final Set<String> disputed = new HashSet<>();
	private final Map<String, Region> regions = new TreeMap<>();
	private final List<Point> places = new ArrayList<>();
	private final STRtree placeIndex = new STRtree();

	static class Region {
		final String fullName;
		String parent;
		int depth = -1;
		double area = Double.MAX_VALUE;
		Geometry geom;
		Geometry eff;
		String timezone;
		final List<BinaryMapDataObject> objects = new ArrayList<>();

		Region(String fullName) {
			this.fullName = fullName;
		}
	}

	record ZonePart(String zone, Geometry geom, IndexedPointInAreaLocator locator) {
		boolean contains(Coordinate c) {
			return locator.locate(c) != Location.EXTERIOR;
		}
	}

	public TimezoneRegionsGenerator(File cacheDir, String release) {
		this.cache = cacheDir;
		this.release = release;
	}

	private File releaseDir() {
		return new File(cache, release);
	}

	public File polygonsDir() {
		return new File(releaseDir(), POLYGONS);
	}

	public boolean isCached() {
		return new File(releaseDir(), REGION_TIMEZONES).exists() && polygonsDir().isDirectory();
	}

	/** Full region name -> zone, as computed by {@link #generate}. */
	public Map<String, String> readRegionTimezones() throws IOException {
		Map<String, String> res = new LinkedHashMap<>();
		for (String line : Files.readAllLines(new File(releaseDir(), REGION_TIMEZONES).toPath())) {
			String[] kv = line.split("\t");
			if (kv.length == 2) {
				res.put(kv[0], kv[1]);
			}
		}
		return res;
	}

	/** Computes the region values and zone polygons from regions.obf built without time zones; writes the cache. */
	public void generate(File regionsObf, File basemap) throws IOException, InterruptedException {
		long t = System.currentTimeMillis();
		readZones(sourceZip(), true);
		readPlaces(basemap);
		readRegions(regionsObf);
		Map<String, Geometry> polygons = build();
		Path dir = polygonsDir().toPath();
		writePolygons(polygons, dir);
		List<String> lines = new ArrayList<>();
		for (Region r : regions.values()) {
			if (r.timezone != null) {
				lines.add(r.fullName + "\t" + r.timezone);
			}
		}
		Files.write(new File(releaseDir(), REGION_TIMEZONES).toPath(), lines);
		System.out.printf("Time zones %s: %d regions, %d zone files in %s (%d s)%n", release, lines.size(),
				polygons.size(), dir, (System.currentTimeMillis() - t) / 1000);
	}

	/**
	 * Checks OsmandRegions.getTimezones() on the built regions.ocbf against the unsimplified zones: the IANA reference
	 * points and the TimezoneMapper cities of resources/test-resources/tz, and all World_basemap_2 cities and towns.
	 * Zone ids are compared through the tzdata "backward" aliases. Returns the number of wrong answers.
	 */
	public int validate(File regionsObf, String repo, File basemap) throws IOException, InterruptedException {
		if (rawIndex.isEmpty()) {
			readZones(sourceZip(), false);
		}
		if (places.isEmpty()) {
			readPlaces(basemap);
		}
		OsmandRegions or = new OsmandRegions(false);
		or.prepareFile(regionsObf.getAbsolutePath());
		JsonObject aliases = readGzipJson(new File(repo, TEST_DATA + "TimezoneMapperAliases.json.gz"));
		int wrong = 0;
		wrong += check("IANA", cases(readGzipJson(new File(repo, TEST_DATA + "TimezoneMapperIANA.json.gz"))), or,
				aliases);
		wrong += check("TimezoneMapper cities",
				cases(readGzipJson(new File(repo, TEST_DATA + "TimezoneMapperBasemap.json.gz"))), or, aliases);
		List<double[]> towns = new ArrayList<>();
		for (Point p : places) {
			towns.add(new double[] { p.getY(), p.getX() });
		}
		wrong += check("basemap cities and towns", towns, or, aliases);
		or.close();
		return wrong;
	}

	private int check(String name, List<double[]> points, OsmandRegions or, JsonObject aliases) throws IOException {
		int inZone = 0, wrong = 0, several = 0;
		List<String> errors = new ArrayList<>();
		for (double[] p : points) {
			Set<String> real = new HashSet<>();
			for (String z : rawZonesAt(new Coordinate(p[1], p[0]))) {
				real.add(normalize(z, aliases));
			}
			if (real.isEmpty()) {
				continue;
			}
			inZone++;
			List<String> answer = or.getTimezones(new LatLon(p[0], p[1]));
			if (answer.size() > 1) {
				several++;
			}
			String first = answer.isEmpty() ? "none" : normalize(answer.get(0), aliases);
			if (!real.contains(first)) {
				wrong++;
				errors.add(String.format(Locale.US, "%.5f %.5f: %s, expected %s", p[0], p[1], answer, real));
			}
		}
		System.out.printf("Time zone check %s: %d points in a zone, %d wrong, %d with several zones%n", name, inZone,
				wrong, several);
		errors.stream().limit(20).forEach(e -> System.out.println("   " + e));
		return wrong;
	}

	private static List<double[]> cases(JsonObject data) {
		List<double[]> res = new ArrayList<>();
		for (JsonElement el : data.getAsJsonArray("cases")) {
			JsonObject c = el.getAsJsonObject();
			res.add(new double[] { c.get("lat").getAsDouble(), c.get("lon").getAsDouble() });
		}
		return res;
	}

	private static String normalize(String zone, JsonObject aliases) {
		while (aliases.has(zone)) {
			zone = aliases.get(zone).getAsString();
		}
		return zone;
	}

	private static JsonObject readGzipJson(File f) throws IOException {
		try (InputStreamReader r = new InputStreamReader(new GZIPInputStream(Files.newInputStream(f.toPath())),
				StandardCharsets.UTF_8)) {
			return new Gson().fromJson(r, JsonObject.class);
		}
	}

	// ------------------------------------------------------------------------------------------------ downloads

	private Path sourceZip() throws IOException, InterruptedException {
		File zip = new File(cache, "timezones-" + release + ".geojson.zip");
		if (!zip.exists()) {
			download(URI.create(String.format(RELEASE_URL, release)), zip);
		}
		return zip.toPath();
	}

	/** World_basemap_2.obf from the cache folder; downloaded when missing. */
	public File basemap() throws IOException, InterruptedException {
		File obf = new File(cache, BASEMAP);
		if (!obf.exists()) {
			File zip = new File(cache, BASEMAP + ".zip");
			download(URI.create(BASEMAP_URL), zip);
			try (ZipInputStream zis = new ZipInputStream(Files.newInputStream(zip.toPath()))) {
				for (ZipEntry e = zis.getNextEntry(); e != null; e = zis.getNextEntry()) {
					if (e.getName().endsWith(".obf")) {
						Files.copy(zis, obf.toPath(), StandardCopyOption.REPLACE_EXISTING);
						break;
					}
				}
			}
			Files.delete(zip.toPath());
		}
		return obf;
	}

	private static void download(URI uri, File target) throws IOException, InterruptedException {
		System.out.println("Downloading " + uri);
		Files.createDirectories(target.getParentFile().toPath());
		HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL)
				.connectTimeout(Duration.ofSeconds(30)).build();
		HttpRequest request = HttpRequest.newBuilder(uri).header("User-Agent", MainUtilities.USER_AGENT)
				.timeout(Duration.ofMinutes(20)).build();
		File tmp = new File(target.getParentFile(), target.getName() + ".part");
		HttpResponse<InputStream> response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
		if (response.statusCode() != 200) {
			throw new IOException(uri + ": HTTP " + response.statusCode());
		}
		try (InputStream in = response.body()) {
			Files.copy(in, tmp.toPath(), StandardCopyOption.REPLACE_EXISTING);
		}
		Files.move(tmp.toPath(), target.toPath(), StandardCopyOption.REPLACE_EXISTING);
	}

	// ------------------------------------------------------------------------------------------------ zones

	private void readZones(Path zip, boolean simplify) throws IOException {
		Map<String, List<Geometry>> parts = new TreeMap<>();
		Gson gson = new Gson();
		try (ZipFile zf = new ZipFile(zip.toFile());
				JsonReader reader = new JsonReader(new InputStreamReader(
						zf.getInputStream(zf.getEntry("combined.json")), StandardCharsets.UTF_8))) {
			reader.beginObject();
			while (reader.hasNext()) {
				if (!reader.nextName().equals("features")) {
					reader.skipValue();
					continue;
				}
				reader.beginArray();
				while (reader.hasNext()) {
					JsonObject f = gson.fromJson(reader, JsonObject.class);
					String tz = f.getAsJsonObject("properties").get("tzid").getAsString();
					JsonObject g = f.getAsJsonObject("geometry");
					JsonArray coords = g.getAsJsonArray("coordinates");
					List<JsonArray> polys = new ArrayList<>();
					if (g.get("type").getAsString().equals("Polygon")) {
						polys.add(coords);
					} else {
						for (JsonElement e : coords) {
							polys.add(e.getAsJsonArray());
						}
					}
					for (JsonArray rings : polys) {
						LinearRing[] holes = new LinearRing[rings.size() - 1];
						for (int i = 1; i < rings.size(); i++) {
							holes[i - 1] = ring(rings.get(i).getAsJsonArray());
						}
						parts.computeIfAbsent(tz, k -> new ArrayList<>())
								.add(GF.createPolygon(ring(rings.get(0).getAsJsonArray()), holes));
					}
				}
				reader.endArray();
			}
			reader.endObject();
		}
		long rawPoints = 0, points = 0;
		for (Map.Entry<String, List<Geometry>> e : parts.entrySet()) {
			Geometry raw = GF.buildGeometry(e.getValue());
			List<Geometry> simple = new ArrayList<>();
			for (int i = 0; i < raw.getNumGeometries(); i++) {
				Geometry p = raw.getGeometryN(i);
				rawIndex.insert(p.getEnvelopeInternal(), new ZonePart(e.getKey(), p, new IndexedPointInAreaLocator(p)));
				rawPoints += p.getNumPoints();
				if (!simplify) {
					continue;
				}
				Geometry s = polygonal(TopologyPreservingSimplifier.simplify(p,
						tolerance(p.getEnvelopeInternal().centre().y, SIMPLIFY_METRES)));
				if (!s.isEmpty()) {
					simple.add(s);
				}
			}
			if (simplify) {
				zones.put(e.getKey(), polygonal(union(simple)));
			}
		}
		if (!simplify) {
			System.out.printf("Zones %d: %d points%n", parts.size(), rawPoints);
			return;
		}
		resolveOverlaps();
		for (Map.Entry<String, Geometry> e : zones.entrySet()) {
			for (int i = 0; i < e.getValue().getNumGeometries(); i++) {
				Geometry p = e.getValue().getGeometryN(i);
				points += p.getNumPoints();
				zoneIndex.insert(p.getEnvelopeInternal(), new ZonePart(e.getKey(), p, new IndexedPointInAreaLocator(p)));
			}
		}
		System.out.printf("Zones %d: %d points, simplified to %.0f m: %d points; disputed %s%n", zones.size(), rawPoints,
				SIMPLIFY_METRES, points, disputed);
	}

	/** Simplification makes neighbours overlap: give each overlap to the zone the unsimplified data has there. */
	@SuppressWarnings("unchecked")
	private void resolveOverlaps() {
		STRtree idx = new STRtree();
		for (Map.Entry<String, Geometry> e : zones.entrySet()) {
			for (int i = 0; i < e.getValue().getNumGeometries(); i++) {
				idx.insert(e.getValue().getGeometryN(i).getEnvelopeInternal(),
						new Object[] { e.getKey(), e.getValue().getGeometryN(i) });
			}
		}
		Map<String, List<Geometry>> remove = new HashMap<>();
		Map<String, Double> overlapKm2 = new TreeMap<>();
		Map<String, List<Geometry>> overlapPieces = new HashMap<>();
		for (Map.Entry<String, Geometry> e : zones.entrySet()) {
			for (int i = 0; i < e.getValue().getNumGeometries(); i++) {
				Geometry a = e.getValue().getGeometryN(i);
				String za = e.getKey();
				for (Object[] b : (List<Object[]>) idx.query(a.getEnvelopeInternal())) {
					String zb = (String) b[0];
					if (za.compareTo(zb) >= 0 || !a.intersects((Geometry) b[1])) {
						continue;
					}
					for (Polygon piece : polygons(overlay(a, (Geometry) b[1], OverlayNG.INTERSECTION))) {
						Set<String> real = rawZonesAt(piece.getInteriorPoint().getCoordinate());
						if (real.contains(za) && real.contains(zb)) {
							String pair = za + "|" + zb;
							overlapKm2.merge(pair, km2(piece), Double::sum);
							overlapPieces.computeIfAbsent(pair, k -> new ArrayList<>()).add(piece);
							continue;
						}
						String loser = real.contains(za) ? zb : za;
						remove.computeIfAbsent(loser, k -> new ArrayList<>()).add(piece);
					}
				}
			}
		}
		for (Map.Entry<String, Double> e : overlapKm2.entrySet()) {
			String[] z = e.getKey().split("\\|");
			if (e.getValue() >= DISPUTED_KM2) {
				// both zones claim a real area (Xinjiang, Abyei, Abkhazia...): the lookup returns both
				disputed.add(z[0]);
				disputed.add(z[1]);
				System.out.printf(Locale.US, "Disputed %s / %s: %.0f km2%n", z[0], z[1], e.getValue());
			} else {
				// slivers where the source polygons of neighbours overlap: one zone is enough
				remove.computeIfAbsent(z[1], k -> new ArrayList<>()).addAll(overlapPieces.get(e.getKey()));
			}
		}
		for (Map.Entry<String, List<Geometry>> e : remove.entrySet()) {
			zones.put(e.getKey(), overlay(zones.get(e.getKey()), union(e.getValue()), OverlayNG.DIFFERENCE));
		}
	}

	@SuppressWarnings("unchecked")
	private Set<String> rawZonesAt(Coordinate c) {
		Set<String> res = new HashSet<>();
		for (ZonePart p : (List<ZonePart>) rawIndex.query(new Envelope(c))) {
			if (p.contains(c)) {
				res.add(p.zone());
			}
		}
		return res;
	}

	// ------------------------------------------------------------------------------------------------ places

	private void readPlaces(File basemap) throws IOException {
		List<Amenity> amenities;
		try (RandomAccessFile file = new RandomAccessFile(basemap, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(file, basemap);
			SearchPoiTypeFilter filter = new SearchPoiTypeFilter() {
				@Override
				public boolean accept(PoiCategory type, String subcategory) {
					return "administrative".equals(type.getKeyName())
							&& ("city".equals(subcategory) || "town".equals(subcategory));
				}

				@Override
				public boolean isEmpty() {
					return false;
				}
			};
			amenities = reader.searchPoi(BinaryMapIndexReader.buildSearchPoiRequest(0, Integer.MAX_VALUE, 0,
					Integer.MAX_VALUE, -1, filter, null));
		}
		for (Amenity a : amenities) {
			Point p = GF.createPoint(new Coordinate(a.getLocation().getLongitude(), a.getLocation().getLatitude()));
			places.add(p);
			placeIndex.insert(p.getEnvelopeInternal(), p);
		}
		System.out.printf("Basemap cities and towns: %d%n", places.size());
	}

	@SuppressWarnings("unchecked")
	private boolean hasPlace(Geometry piece) {
		for (Point p : (List<Point>) placeIndex.query(piece.getEnvelopeInternal())) {
			if (piece.isWithinDistance(p, 0.0003)) {
				return true;
			}
		}
		return false;
	}

	// ------------------------------------------------------------------------------------------------ regions

	private void readRegions(File obf) throws IOException {
		Map<Long, BinaryMapDataObject> objects = new LinkedHashMap<>();
		try (RandomAccessFile raf = new RandomAccessFile(obf, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(raf, obf);
			BinaryMapIndexReader.SearchRequest<BinaryMapDataObject> sr = BinaryMapIndexReader.buildSearchRequest(0,
					Integer.MAX_VALUE, 0, Integer.MAX_VALUE, 5, (types, index) -> true,
					new ResultMatcher<BinaryMapDataObject>() {
						@Override
						public boolean publish(BinaryMapDataObject o) {
							objects.putIfAbsent(o.getId(), o);
							return false;
						}

						@Override
						public boolean isCancelled() {
							return false;
						}
					});
			sr.log = false;
			reader.searchMapIndex(sr);
		}
		for (BinaryMapDataObject o : objects.values()) {
			String kind = tag(o, "osmand_region");
			String fullName = text(o, OsmandRegions.FIELD_REGION_FULL_NAME);
			if (fullName == null || TZ_KIND.equals(kind)) {
				continue;
			}
			Region r = regions.computeIfAbsent(fullName, Region::new);
			String parent = text(o, OsmandRegions.FIELD_REGION_PARENT_NAME);
			if (parent != null) {
				r.parent = parent;
			}
			if (o.getPointsLength() >= 3) {
				r.objects.add(o);
				if ("yes".equals(kind)) {
					r.area = OsmandRegions.getArea(o);
				}
			}
		}
		for (Region r : regions.values()) {
			depth(r);
			for (BinaryMapDataObject o : r.objects) {
				Geometry g = evenOdd(o);
				if (g != null && !g.isEmpty()) {
					r.geom = r.geom == null ? g : overlay(r.geom, g, OverlayNG.SYMDIFFERENCE);
				}
			}
		}
		System.out.printf("Regions: %d%n", regions.size());
	}

	private int depth(Region r) {
		if (r.depth < 0) {
			Region p = r.parent == null ? null : regions.get(r.parent);
			r.depth = p == null ? 0 : depth(p) + 1;
		}
		return r.depth;
	}

	private static String tag(BinaryMapDataObject o, String tag) {
		MapIndex mi = o.getMapIndex();
		for (int t : o.getTypes()) {
			TagValuePair tv = mi.decodeType(t);
			if (tv != null && tv.tag.equals(tag)) {
				return tv.value;
			}
		}
		return null;
	}

	private static String text(BinaryMapDataObject o, String tag) {
		Integer rule = o.getMapIndex().getRule(tag, null);
		return rule == null ? null : o.getNameByType(rule);
	}

	/** Same rule as OsmandRegions.contain: a self-intersecting ring keeps the faces with an odd crossing count. */
	private static Geometry evenOdd(BinaryMapDataObject o) {
		Coordinate[] cs = new Coordinate[o.getPointsLength() + 1];
		for (int i = 0; i < o.getPointsLength(); i++) {
			cs[i] = new Coordinate(MapUtils.get31LongitudeX(o.getPoint31XTile(i)),
					MapUtils.get31LatitudeY(o.getPoint31YTile(i)));
		}
		cs[cs.length - 1] = cs[0];
		if (cs.length < 4) {
			return null;
		}
		Polygon p = GF.createPolygon(cs);
		if (p.isValid()) {
			return p;
		}
		Polygonizer pz = new Polygonizer();
		pz.add(OverlayNGRobust.union(p.getExteriorRing()));
		List<Geometry> keep = new ArrayList<>();
		for (Object f : pz.getPolygons()) {
			Polygon face = (Polygon) f;
			Coordinate ip = face.getInteriorPoint().getCoordinate();
			if (rayContains(cs, ip.x, ip.y)) {
				keep.add(face);
			}
		}
		return keep.isEmpty() ? null : union(keep);
	}

	private static boolean rayContains(Coordinate[] ring, double x, double y) {
		boolean inside = false;
		for (int i = 0, j = ring.length - 1; i < ring.length; j = i++) {
			if ((ring[i].y > y) != (ring[j].y > y)
					&& x < (ring[j].x - ring[i].x) * (y - ring[i].y) / (ring[j].y - ring[i].y) + ring[i].x) {
				inside = !inside;
			}
		}
		return inside;
	}

	/** Lookup order of OsmandRegions.getTimezones: deeper region first, then smaller area, then name. */
	private static boolean before(Region s, Region r) {
		if (s.depth != r.depth) {
			return s.depth > r.depth;
		}
		if (s.area != r.area) {
			return s.area < r.area;
		}
		return s.fullName.compareTo(r.fullName) < 0;
	}

	// ------------------------------------------------------------------------------------------------ build

	@SuppressWarnings("unchecked")
	private Map<String, Geometry> build() {
		STRtree regionIndex = new STRtree();
		for (Region r : regions.values()) {
			if (r.geom != null) {
				regionIndex.insert(r.geom.getEnvelopeInternal(), r);
			}
		}
		Map<String, List<Geometry>> pieces = new TreeMap<>();
		int tagOnly = 0, split = 0;
		for (Region r : regions.values()) {
			if (r.geom == null) {
				continue;
			}
			List<Geometry> higher = new ArrayList<>();
			for (Region s : (List<Region>) regionIndex.query(r.geom.getEnvelopeInternal())) {
				if (s != r && before(s, r) && s.geom.intersects(r.geom)) {
					higher.add(s.geom);
				}
			}
			r.eff = higher.isEmpty() ? r.geom : overlay(r.geom, union(higher), OverlayNG.DIFFERENCE);
			Map<String, Geometry> parts = zonesOf(r.eff.isEmpty() ? r.geom : r.eff);
			if (parts.isEmpty()) {
				continue;
			}
			String major = null;
			for (Map.Entry<String, Geometry> e : parts.entrySet()) {
				if (major == null || e.getValue().getArea() > parts.get(major).getArea()) {
					major = e.getKey();
				}
			}
			r.timezone = major;
			if (parts.size() == 1 || r.eff.isEmpty()) {
				tagOnly++;
				continue;
			}
			split++;
			List<Geometry> others = new ArrayList<>();
			for (Map.Entry<String, Geometry> e : parts.entrySet()) {
				if (!e.getKey().equals(major)) {
					others.add(e.getValue());
					for (Polygon piece : polygons(e.getValue())) {
						if (width(piece) < MIN_WIDTH_METRES && !hasPlace(piece)) {
							continue;
						}
						pieces.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).add(cover(piece, e.getKey()));
					}
				}
			}
			if (disputed.contains(major)) {
				// where the region's own zone overlaps another one, both must be returned
				for (Polygon piece : polygons(overlay(parts.get(major), union(others), OverlayNG.INTERSECTION))) {
					pieces.computeIfAbsent(major, k -> new ArrayList<>()).add(cover(piece, major));
				}
			}
		}
		Map<String, Geometry> polygons = new TreeMap<>();
		for (Map.Entry<String, List<Geometry>> e : pieces.entrySet()) {
			polygons.put(e.getKey(), polygonal(TopologyPreservingSimplifier.simplify(union(e.getValue()), 1e-9)));
		}
		int fixes = fixPlaces(polygons);
		long rings = 0, points = 0;
		for (Geometry g : polygons.values()) {
			for (Polygon p : polygons(g)) {
				rings += 1 + p.getNumInteriorRing();
				points += p.getNumPoints();
			}
		}
		int noGeom = 0, noZone = 0;
		List<String> sample = new ArrayList<>();
		for (Region r : regions.values()) {
			if (r.geom == null) {
				noGeom++;
			} else if (r.timezone == null) {
				noZone++;
				if (sample.size() < 15) {
					sample.add(r.fullName + "(" + r.objects.size() + " objs, area " + r.geom.getArea() + ")");
				}
			}
		}
		System.out.printf("Regions without geometry %d, with geometry but no zone %d: %s%n", noGeom, noZone, sample);
		System.out.printf("Regions with one zone %d, with zone polygons %d; fixed places %d; polygons: %d zones, "
				+ "%d rings, %d points%n", tagOnly, split, fixes, polygons.size(), rings, points);
		return polygons;
	}

	@SuppressWarnings("unchecked")
	private Map<String, Geometry> zonesOf(Geometry area) {
		Map<String, List<Geometry>> parts = new TreeMap<>();
		for (ZonePart z : (List<ZonePart>) zoneIndex.query(area.getEnvelopeInternal())) {
			if (!z.geom().intersects(area)) {
				continue;
			}
			List<Polygon> ps = polygons(overlay(area, z.geom(), OverlayNG.INTERSECTION));
			if (!ps.isEmpty()) {
				parts.computeIfAbsent(z.zone(), k -> new ArrayList<>()).addAll(ps);
			}
		}
		Map<String, Geometry> res = new TreeMap<>();
		parts.forEach((k, v) -> res.put(k, union(v)));
		return res;
	}

	/** The piece itself, or the zone clipped by the piece's bbox or convex hull, whichever has fewer points. */
	@SuppressWarnings("unchecked")
	private Geometry cover(Geometry piece, String zone) {
		Envelope env = new Envelope(piece.getEnvelopeInternal());
		env.expandBy(1e-7);
		List<Geometry> local = new ArrayList<>();
		for (ZonePart z : (List<ZonePart>) zoneIndex.query(env)) {
			if (z.zone().equals(zone)) {
				local.add(z.geom());
			}
		}
		Geometry zoneGeom = union(local);
		Geometry best = piece;
		for (Geometry clip : new Geometry[] { GF.toGeometry(env), piece.convexHull() }) {
			Geometry c = overlay(zoneGeom, clip, OverlayNG.INTERSECTION);
			if (!c.isEmpty() && c.getNumPoints() < best.getNumPoints()) {
				best = c;
			}
		}
		return best;
	}

	/**
	 * A city/town whose answer (zone polygons, then the region value) is not its unsimplified zone gets a piece of
	 * the unsimplified zone around it; the piece is removed from the polygons of the other zones.
	 */
	@SuppressWarnings("unchecked")
	private int fixPlaces(Map<String, Geometry> polygons) {
		Map<String, IndexedPointInAreaLocator> locators = new HashMap<>();
		polygons.forEach((k, v) -> locators.put(k, new IndexedPointInAreaLocator(v)));
		STRtree regionIndex = new STRtree();
		for (Region r : regions.values()) {
			if (r.geom != null && r.timezone != null) {
				regionIndex.insert(r.geom.getEnvelopeInternal(), new Object[] { r, new IndexedPointInAreaLocator(r.geom) });
			}
		}
		Map<String, List<Geometry>> fix = new TreeMap<>();
		int fixed = 0;
		for (Point p : places) {
			Coordinate c = p.getCoordinate();
			Set<String> real = rawZonesAt(c);
			if (real.isEmpty()) {
				continue;
			}
			Set<String> answer = new HashSet<>();
			for (Map.Entry<String, IndexedPointInAreaLocator> e : locators.entrySet()) {
				if (e.getValue().locate(c) != Location.EXTERIOR) {
					answer.add(e.getKey());
				}
			}
			if (answer.isEmpty()) {
				Region best = null;
				for (Object[] o : (List<Object[]>) regionIndex.query(new Envelope(c))) {
					Region r = (Region) o[0];
					if (((IndexedPointInAreaLocator) o[1]).locate(c) != Location.EXTERIOR
							&& (best == null || before(r, best))) {
						best = r;
					}
				}
				if (best != null) {
					answer.add(best.timezone);
				}
			}
			if (!answer.isEmpty() && answer.stream().noneMatch(real::contains)) {
				fixed++;
				double dLat = FIX_RADIUS_METRES / METRES_PER_DEGREE;
				double dLon = dLat / Math.max(0.05, Math.cos(Math.toRadians(c.y)));
				Geometry box = GF.toGeometry(new Envelope(c.x - dLon, c.x + dLon, c.y - dLat, c.y + dLat));
				for (ZonePart z : (List<ZonePart>) rawIndex.query(new Envelope(c))) {
					if (real.contains(z.zone()) && z.contains(c)) {
						Geometry piece = polygonal(TopologyPreservingSimplifier.simplify(
								overlay(z.geom(), box, OverlayNG.INTERSECTION), tolerance(c.y, 100)));
						fix.computeIfAbsent(z.zone(), k -> new ArrayList<>()).add(piece);
					}
				}
			}
		}
		for (Map.Entry<String, List<Geometry>> e : fix.entrySet()) {
			Geometry f = union(e.getValue());
			for (Map.Entry<String, Geometry> o : new ArrayList<>(polygons.entrySet())) {
				if (!o.getKey().equals(e.getKey()) && !disputed.contains(o.getKey()) && o.getValue().intersects(f)) {
					polygons.put(o.getKey(), overlay(o.getValue(), f, OverlayNG.DIFFERENCE));
				}
			}
			Geometry cur = polygons.get(e.getKey());
			polygons.put(e.getKey(), cur == null ? f : union(List.of(cur, f)));
		}
		return fixed;
	}

	// ------------------------------------------------------------------------------------------------ output

	private void writePolygons(Map<String, Geometry> polygons, Path dir) throws IOException {
		Files.createDirectories(dir);
		try (var old = Files.list(dir)) {
			for (Path p : old.filter(f -> f.toString().endsWith(".poly")).toList()) {
				Files.delete(p);
			}
		}
		for (Map.Entry<String, Geometry> e : polygons.entrySet()) {
			Path file = dir.resolve(e.getKey().replace('/', '_') + ".poly");
			try (BufferedWriter w = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
				w.write(e.getKey() + "\n");
				int n = 0;
				for (Polygon p : polygons(e.getValue())) {
					writeRing(w, String.valueOf(++n), p.getExteriorRing().getCoordinates());
					for (int h = 0; h < p.getNumInteriorRing(); h++) {
						writeRing(w, "!" + (++n), p.getInteriorRingN(h).getCoordinates());
					}
				}
				w.write("END\n");
			}
		}
	}

	private static void writeRing(BufferedWriter w, String name, Coordinate[] cs) throws IOException {
		w.write(name + "\n");
		for (Coordinate c : cs) {
			w.write(String.format(Locale.US, "   %.7f   %.7f%n", c.x, c.y));
		}
		w.write("END\n");
	}

	// ------------------------------------------------------------------------------------------------ geometry

	private static LinearRing ring(JsonArray pts) {
		Coordinate[] cs = new Coordinate[pts.size()];
		for (int i = 0; i < cs.length; i++) {
			JsonArray p = pts.get(i).getAsJsonArray();
			cs[i] = new Coordinate(p.get(0).getAsDouble(), p.get(1).getAsDouble());
		}
		return GF.createLinearRing(cs);
	}

	private static double tolerance(double lat, double metres) {
		return metres / METRES_PER_DEGREE / Math.max(0.2, Math.cos(Math.toRadians(lat)));
	}

	private static double km2(Geometry g) {
		return g.getArea() * Math.cos(Math.toRadians(g.getCentroid().getY())) * METRES_PER_DEGREE * METRES_PER_DEGREE / 1e6;
	}

	/** Mean width of a piece in metres: 2 * area / perimeter. */
	private static double width(Geometry g) {
		double c = Math.cos(Math.toRadians(g.getCentroid().getY()));
		double area = g.getArea() * c * METRES_PER_DEGREE * METRES_PER_DEGREE;
		double perimeter = g.getLength() * METRES_PER_DEGREE * Math.sqrt((1 + c * c) / 2);
		return perimeter == 0 ? 0 : 2 * area / perimeter;
	}

	static List<Polygon> polygons(Geometry g) {
		List<Polygon> res = new ArrayList<>();
		for (int i = 0; i < g.getNumGeometries(); i++) {
			Geometry c = g.getGeometryN(i);
			if (c instanceof Polygon p && !p.isEmpty() && p.getArea() > 0) {
				res.add(p);
			} else if (c instanceof MultiPolygon mp) {
				res.addAll(polygons(mp));
			}
		}
		return res;
	}

	/** Only the polygons of an overlay result (it may also hold lines and points). */
	static Geometry polygonal(Geometry g) {
		List<Polygon> ps = polygons(g);
		return ps.size() == 1 ? ps.get(0) : GF.createMultiPolygon(ps.toArray(new Polygon[0]));
	}

	static Geometry union(List<Geometry> gs) {
		if (gs.isEmpty()) {
			return GF.createMultiPolygon();
		}
		Geometry all = GF.buildGeometry(gs);
		try {
			return polygonal(OverlayNGRobust.union(all));
		} catch (RuntimeException e) {
			return polygonal(UnaryUnionNG.union(GeometryFixer.fix(all), GRID));
		}
	}

	/** OverlayNG; invalid input (self-touching rings) is fixed first, the last resort is snap-rounding to ~1 cm. */
	static Geometry overlay(Geometry a, Geometry b, int op) {
		try {
			return polygonal(OverlayNGRobust.overlay(a, b, op));
		} catch (RuntimeException e) {
			Geometry fa = GeometryFixer.fix(a), fb = GeometryFixer.fix(b);
			try {
				return polygonal(OverlayNGRobust.overlay(fa, fb, op));
			} catch (RuntimeException e2) {
				return polygonal(OverlayNG.overlay(fa, fb, op, GRID));
			}
		}
	}
}
