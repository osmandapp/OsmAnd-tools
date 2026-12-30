package net.osmand.server.api.turnlanes;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.data.LatLon;
import net.osmand.map.OsmandRegions;
import net.osmand.router.RoutePlannerFrontEnd;
import net.osmand.router.RouteSegmentResult;
import net.osmand.router.RoutingConfiguration;
import net.osmand.router.RoutingContext;
import net.osmand.server.api.turnlanes.TurnLanesContext.Place;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Dataset;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.ExitPlace;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Trip;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.TripRow;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run;
import net.osmand.tester.GenerateTurnLanesTest;
import net.osmand.util.Algorithms;

/**
 * Stage 1: a dataset, trips between random buildings of the maps or, all exits, from the places of a run to every road
 * out of them, and every step of them with the facts of its place.
 * The steps are written once; what the builds say there comes from {@link TurnLanesRunService}.
 */
@Service
public class TurnLanesGenService extends TurnLanesBaseService {

	public static final int LIMIT_TRIPS = 400;
	/** of a dataset of all exits */
	public static final int EXIT_PLACES = 3000;
	/** places driven to their exits in one routing context */
	private static final int CONTEXT_PLACES = 200;
	/** trips of the version before read at once */
	private static final int PAGE = 200;

	public static class DatasetRequest {
		public String name;
		public String labels;
		public String obfFolder;
		/** comma separated, all the maps of the folder when empty */
		public String obfPrefixes;
		/** trips over all the maps */
		public Integer limitTrips;
		/** trips through one junction at most, no limit when null */
		public Integer maxDriveWays;
		/** steps of a trip at most, no limit when null: a longer trip is left out */
		public Integer maxSteps;
		public String profile;
		/** which junctions maxDriveWays counts: with a road of this class or a higher one, all when empty */
		public String level;
		public Double minKm;
		public Double maxKm;
		/** all exits: the run whose places the trips go through to every road out; limitTrips is of places then */
		public Long exitsOf;
	}

	public record ObfFile(String name, long size) {
	}

	/** the trips of a dataset of one map, date: when the map was made */
	public record ObfTrips(String name, String date, int trips, int steps) {
	}

	/** a map of a dataset that is another one now; made: when the one of the dataset was made, now: null when there is none */
	public record ChangedMap(String name, String made, String now) {
	}

	public record TripSteps(Trip trip, List<Step> steps) {
	}

	@Value("${tile-server.obf.location:}")
	private String defaultObfFolder;

	public String getDefaultObfFolder() {
		return defaultObfFolder;
	}

	/** the .obf files of the folder whose name starts with one of the prefixes, all of them when none are given */
	public List<ObfFile> listObfs(String folder, String prefixes) {
		check(!Algorithms.isEmpty(folder), "OBF folder is not set");
		File[] files = new File(folder).listFiles();
		check(files != null, "Not a folder: " + folder);
		List<String> starts = Arrays.stream(text(prefixes).toLowerCase(Locale.ROOT).split(",")).map(String::trim)
				.filter(p -> !p.isEmpty()).toList();
		List<ObfFile> out = new ArrayList<>();
		for (File f : files) {
			String name = f.getName().toLowerCase(Locale.ROOT);
			if (f.isFile() && name.endsWith(".obf") && (starts.isEmpty() || starts.stream().anyMatch(name::startsWith))) {
				out.add(new ObfFile(f.getName(), f.length()));
			}
		}
		out.sort(Comparator.comparing(ObfFile::name));
		return out;
	}

	// ---------------------------------------------------------------- dataset

	/** the trips are generated at once, after the jobs queued before it */
	public Dataset create(DatasetRequest req) {
		Dataset d = new Dataset();
		d.name = text(req.name);
		check(!d.name.isEmpty(), "Name is not set");
		d.labels = text(req.labels);
		if (req.exitsOf != null) {
			return createExits(d, req);
		}
		d.limitTrips = req.limitTrips == null ? LIMIT_TRIPS : req.limitTrips;
		check(d.limitTrips > 0, "Limit of trips: 1 or more");
		d.maxDriveWays = req.maxDriveWays;
		check(d.maxDriveWays == null || d.maxDriveWays > 0, "Max drive ways: 1 or more, or empty");
		d.maxSteps = req.maxSteps;
		check(d.maxSteps == null || d.maxSteps > 0, "Max steps: 1 or more, or empty");
		GenerateTurnLanesTest.Options defaults = new GenerateTurnLanesTest.Options();
		d.profile = text(req.profile).isEmpty() ? defaults.profile : text(req.profile);
		d.level = text(req.level).isEmpty() ? null : text(req.level);
		check(d.level == null || GenerateTurnLanesTest.HIGHWAYS.contains(d.level),
				"Highway level: one of " + GenerateTurnLanesTest.HIGHWAYS);
		d.minKm = req.minKm == null ? defaults.minKm : req.minKm;
		d.maxKm = req.maxKm == null ? defaults.maxKm : req.maxKm;
		check(d.minKm >= 0 && d.minKm < d.maxKm, "Trip length: min below max");
		String folder = text(req.obfFolder).isEmpty() ? defaultObfFolder : text(req.obfFolder);
		d.obfPrefixes = text(req.obfPrefixes);
		List<ObfFile> obfs = listObfs(folder, d.obfPrefixes);
		check(!obfs.isEmpty(), "No .obf in " + folder + " matches the prefixes");
		d.obfFolder = new File(folder).getAbsolutePath();
		d.created = System.currentTimeMillis();
		d.status = Status.QUEUED;
		datasets.insert(d);
		submit(d.id, datasets::setStatus, job -> generate(d, obfs, job));
		return getDataset(d.id);
	}

	/** all exits: of the places of a run, the maps and the profile are the ones of its dataset */
	private Dataset createExits(Dataset d, DatasetRequest req) {
		Run run = found(runs.find(req.exitsOf), "run", req.exitsOf);
		checkState(run.status == Status.DONE, "Run " + run.id + " is " + run.status + ", not DONE");
		Dataset source = getDataset(run.datasetId);
		check(source.routes, "The trips of dataset " + source.name + " have no routes");
		d.exitsOf = run.id;
		d.limitTrips = req.limitTrips == null ? EXIT_PLACES : req.limitTrips;
		check(d.limitTrips > 0, "Places: 1 or more");
		d.profile = source.profile;
		d.obfFolder = source.obfFolder;
		d.created = System.currentTimeMillis();
		d.status = Status.QUEUED;
		datasets.insert(d);
		submit(d.id, datasets::setStatus, job -> generateExits(d, source, job));
		return getDataset(d.id);
	}

	/** the maps of a dataset that are not in its folder any more: other ones under the same names have other roads */
	public static List<ChangedMap> changedMaps(Dataset d) throws IOException {
		List<ChangedMap> out = new ArrayList<>();
		if (d.obfs != null) {
			for (JsonElement e : GSON.fromJson(d.obfs, JsonArray.class)) {
				JsonObject map = e.getAsJsonObject();
				String name = map.get("name").getAsString(), made = map.get("date").getAsString();
				File obf = new File(d.obfFolder, name);
				String now = obf.isFile() ? dateCreated(obf) : null;
				if (!made.equals(now)) {
					out.add(new ChangedMap(name, made, now));
				}
			}
		}
		return out;
	}

	/**
	 * The trips of a dataset on the maps there are now, as another dataset: the runs of the one before keep their steps.
	 * What was marked on it is known on the new one, see TurnLanesAssessmentRepository.findKnown.
	 */
	public synchronized Dataset createVersion(long id) throws IOException {
		Dataset source = getDataset(id);
		checkState(source.status == Status.DONE, "Dataset " + source.name + " is " + source.status + ", not DONE");
		check(source.exitsOf == null, "Dataset " + source.name + " is of all exits: make another one of a run on the new maps");
		for (Dataset v : datasets.findVersions(id)) {
			checkState(v.status == Status.FAILED || v.status == Status.CANCELLED,
					"Dataset " + source.name + " has a newer version: " + v.name);
		}
		List<ChangedMap> changed = changedMaps(source);
		checkState(!changed.isEmpty(), "The maps of dataset " + source.name + " are the same");
		for (ChangedMap m : changed) {
			checkState(m.now != null, "No map " + new File(source.obfFolder, m.name));
		}
		int version = 2;
		for (Long older = source.versionOf; older != null; older = getDataset(older).versionOf) {
			version++;
		}
		Dataset d = new Dataset();
		d.name = source.name.replaceFirst(" v" + (version - 1) + "$", "") + " v" + version;
		d.labels = source.labels;
		d.versionOf = source.id;
		d.obfFolder = source.obfFolder;
		d.obfPrefixes = source.obfPrefixes;
		d.limitTrips = source.progress;
		d.maxDriveWays = source.maxDriveWays;
		d.maxSteps = source.maxSteps;
		d.profile = source.profile;
		d.level = source.level;
		d.minKm = source.minKm;
		d.maxKm = source.maxKm;
		d.created = System.currentTimeMillis();
		d.status = Status.QUEUED;
		datasets.insert(d);
		submit(d.id, datasets::setStatus, job -> generateVersion(d, source, job));
		return getDataset(d.id);
	}

	public List<Dataset> list() {
		List<Dataset> out = datasets.findAll();
		out.forEach(d -> d.phase = phase(d.id));
		return out;
	}

	/** the name and the labels only: the rest says how the trips were made */
	public Dataset update(long id, String name, String labels) {
		Dataset d = getDataset(id);
		check(name == null || !text(name).isEmpty(), "Name is not set");
		datasets.setNameAndLabels(id, name == null ? d.name : text(name), labels == null ? d.labels : text(labels));
		return getDataset(id);
	}

	public void delete(long id) {
		Dataset d = getDataset(id);
		checkState(!isActive(id), "Dataset " + d.name + " is being generated: cancel it first");
		checkState(d.runs == 0, "Dataset " + d.name + " has runs (" + d.runs + "): delete them first");
		datasets.delete(id);
	}

	/** of one map, of all of them when null */
	public List<TripRow> trips(long datasetId, String obf, String sort, boolean desc, int offset, int limit) {
		getDataset(datasetId);
		return datasets.findTripRows(datasetId, obf, sort, desc, offset, limit);
	}

	/** the maps the trips are of, in the order they were taken */
	public List<ObfTrips> obfs(long datasetId) {
		Dataset d = getDataset(datasetId);
		Map<String, JsonObject> used = new HashMap<>();
		if (d.obfs != null) {
			GSON.fromJson(d.obfs, JsonArray.class).forEach(e -> used.put(e.getAsJsonObject().get("name").getAsString(),
					e.getAsJsonObject()));
		}
		// a map is written to dataset.obfs when it is done: the one in work has trips already, but no date
		return datasets.countByObf(datasetId).stream().map(c -> {
			JsonObject map = used.get(c.obf());
			return new ObfTrips(c.obf(), map == null ? null : map.get("date").getAsString(), c.trips(), c.steps());
		}).toList();
	}

	public TripSteps trip(long datasetId, int num) {
		return new TripSteps(found(datasets.findTrip(datasetId, num), "trip", num), datasets.findSteps(datasetId, num));
	}

	// ---------------------------------------------------------------- generation

	private String generate(Dataset d, List<ObfFile> obfs, Job job) throws Exception {
		GenerateTurnLanesTest.Options options = new GenerateTurnLanesTest.Options();
		options.profile = d.profile;
		options.minKm = d.minKm;
		options.maxKm = d.maxKm;
		OsmandRegions regions = regions(d.obfFolder);
		GenerateTurnLanesTest generator = new GenerateTurnLanesTest(options, new GenerateTurnLanesTest.Progress() {
			@Override
			public void drives(int done, int total, int points) {
				// the trips are counted as they are written
			}

			@Override
			public boolean isCancelled() {
				return job.isCancelled();
			}
		});
		TripWriter writer = new TripWriter(d);
		JsonArray used = new JsonArray();
		List<String> broken = new ArrayList<>();
		for (int i = 0; i < obfs.size() && !job.isCancelled(); i++) {
			File obf = new File(d.obfFolder, obfs.get(i).name());
			// what a map could not give goes to the ones after it
			int share = (int) Math.ceil((d.limitTrips - writer.num) / (double) (obfs.size() - i));
			if (share == 0) {
				break;
			}
			job.phase = obf.getName() + " (" + (i + 1) + " of " + obfs.size() + ")";
			try {
				JsonObject map = describe(obf);
				writer.obf = obf.getName();
				// a map draws the same trips whatever maps are beside it
				options.seed = d.created + obf.getName().hashCode();
				if (generator.generateTrips(obf, regions, share, writer) > 0) {
					used.add(map);
					datasets.setObfs(d.id, GSON.toJson(used));
				}
			} catch (IOException | RuntimeException e) {
				// one broken map should not cost the others
				log.error("Turn-lanes dataset " + d.name + ": " + obf.getName() + " failed", e);
				broken.add(obf.getName() + ": " + e.getMessage());
			}
		}
		String skipped = broken.isEmpty() ? "" : "Failed maps: " + String.join("; ", broken);
		if (writer.num == 0 && !job.isCancelled()) {
			throw new IOException(skipped.isEmpty() ? "No trips of " + d.minKm + "-" + d.maxKm + " km found" : skipped);
		}
		datasets.countPlaces(d.id);
		return skipped.isEmpty() ? null : skipped;
	}

	/** the trips of the source in their order: as they are when their map is the same, else searched on the new one */
	private String generateVersion(Dataset d, Dataset source, Job job) throws Exception {
		GenerateTurnLanesTest.Options options = new GenerateTurnLanesTest.Options();
		options.profile = d.profile;
		GenerateTurnLanesTest generator = new GenerateTurnLanesTest(options, null);
		Map<String, JsonObject> made = new HashMap<>();
		GSON.fromJson(source.obfs, JsonArray.class).forEach(e -> made.put(e.getAsJsonObject().get("name").getAsString(),
				e.getAsJsonObject()));
		TripWriter writer = new TripWriter(d);
		JsonArray used = new JsonArray();
		// of the maps come to so far, null of one that is the same: the trips of the maps may be mixed
		Map<String, BinaryMapIndexReader> readers = new HashMap<>();
		int done = 0;
		try {
			for (List<Trip> page; !(page = datasets.findTrips(source.id, done, PAGE)).isEmpty(); done += page.size()) {
				for (Trip t : page) {
					if (job.isCancelled()) {
						return null;
					}
					writer.obf = t.obf();
					job.phase = t.obf();
					if (!readers.containsKey(t.obf())) {
						File obf = new File(d.obfFolder, t.obf());
						JsonObject map = made.get(t.obf());
						boolean same = map != null && map.get("date").getAsString().equals(dateCreated(obf));
						used.add(same ? map : describe(obf));
						readers.put(t.obf(), same ? null : new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf));
						datasets.setObfs(d.id, GSON.toJson(used));
					}
					BinaryMapIndexReader reader = readers.get(t.obf());
					if (reader == null) {
						writer.copy(t, datasets.findSteps(source.id, t.num()));
					} else {
						generator.generateTrip(reader, latLon(t.start()), latLon(t.end()), t.leftSide(),
								(start, end, leftSide, route, ctx) -> {
									writer.write(start, end, leftSide, TurnLanesContext.route(ctx), TurnLanesContext.places(route, ctx));
									return true;
								});
					}
				}
			}
		} finally {
			for (BinaryMapIndexReader reader : readers.values()) {
				if (reader != null) {
					reader.close();
				}
			}
		}
		check(writer.num > 0, "No trip has a route on the new maps");
		datasets.countPlaces(d.id);
		return writer.num == done ? null : (done - writer.num) + " of " + done + " trips have no route on the new maps";
	}

	private static LatLon latLon(String s) {
		String[] p = s.split(",");
		return new LatLon(Double.parseDouble(p[0].trim()), Double.parseDouble(p[1].trim()));
	}

	/**
	 * All exits: the places of the run with a collision and the others in turn, each in an order of their own, and
	 * every exit of a place, see {@link TurnLanesExits}.
	 */
	private String generateExits(Dataset d, Dataset source, Job job) throws Exception {
		job.phase = "Places";
		Random rnd = new Random(d.created);
		List<ExitPlace> hit = new ArrayList<>(), rest = new ArrayList<>();
		datasets.findExitPlaces(d.exitsOf, source.id).forEach(p -> (p.collided() ? hit : rest).add(p));
		Collections.shuffle(hit, rnd);
		Collections.shuffle(rest, rnd);
		Map<String, List<ExitPlace>> byObf = new TreeMap<>();
		Map<Integer, Trip> trips = new HashMap<>();
		int picked = 0, collided = 0;
		for (int i = 0; picked < d.limitTrips && (i < hit.size() || i < rest.size()); i++) {
			for (ExitPlace p : i < hit.size() && i < rest.size() ? List.of(hit.get(i), rest.get(i))
					: List.of(i < hit.size() ? hit.get(i) : rest.get(i))) {
				Trip t = trips.computeIfAbsent(p.tripNum(), n -> datasets.findTrip(source.id, n).orElse(null));
				if (picked < d.limitTrips && t != null && t.route() != null) {
					byObf.computeIfAbsent(t.obf(), x -> new ArrayList<>()).add(p);
					picked++;
					collided += p.collided() ? 1 : 0;
				}
			}
		}
		TripWriter writer = new TripWriter(d);
		JsonArray used = new JsonArray();
		int found = 0, done = 0;
		for (Map.Entry<String, List<ExitPlace>> e : byObf.entrySet()) {
			File obf = new File(d.obfFolder, e.getKey());
			writer.obf = obf.getName();
			BinaryMapIndexReader reader = new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
			try {
				TurnLanesExits exits = null;
				int here = 0;
				for (ExitPlace p : e.getValue()) {
					if (job.isCancelled()) {
						return null;
					}
					// a context of its own now and then: it keeps the roads it has loaded
					if (here++ % CONTEXT_PLACES == 0) {
						exits = new TurnLanesExits(exitsContext(d.profile, reader));
					}
					job.phase = obf.getName() + ", place " + ++done + " of " + picked;
					Trip t = trips.get(p.tripNum());
					List<TurnLanesExits.Exit> ways = exits.exits(t.route(), p.inWay(), p.node(), t.leftSide());
					found += ways.isEmpty() ? 0 : 1;
					for (TurnLanesExits.Exit x : ways) {
						writer.write(x.start(), x.end(), t.leftSide(), x.route(), x.places());
					}
				}
			} finally {
				reader.close();
			}
			used.add(describe(obf));
			datasets.setObfs(d.id, GSON.toJson(used));
		}
		check(writer.num > 0, "No trip to an exit could be made of " + picked + " places");
		datasets.setExits(d.id, picked, collided, found);
		datasets.countPlaces(d.id);
		return null;
	}

	private static RoutingContext exitsContext(String profile, BinaryMapIndexReader reader) {
		Map<String, String> params = new HashMap<>();
		params.put(profile, "true");
		RoutingConfiguration config = RoutingConfiguration.getDefault().build(profile,
				new RoutingConfiguration.RoutingMemoryLimits(GenerateTurnLanesTest.MEMORY_ROUTING_LIMIT_MB,
						RoutingConfiguration.DEFAULT_NATIVE_MEMORY_LIMIT), params);
		return new RoutePlannerFrontEnd().buildRoutingContext(config, null, new BinaryMapIndexReader[] {reader},
				RoutePlannerFrontEnd.RouteCalculationMode.NORMAL);
	}

	/** writes the trips as they are found, each in its own transaction */
	private class TripWriter implements GenerateTurnLanesTest.TripConsumer {
		private final Dataset dataset;
		/** trips through a junction so far, by its node */
		private final Map<String, Integer> driveWays = new HashMap<>();
		private String obf;
		private int num;

		TripWriter(Dataset dataset) {
			this.dataset = dataset;
		}

		@Override
		public boolean take(LatLon start, LatLon end, boolean leftSide, List<RouteSegmentResult> route,
		                    RoutingContext ctx) {
			List<Place> places = TurnLanesContext.places(route, ctx);
			if (dataset.maxSteps != null && places.size() > dataset.maxSteps) {
				return false;
			}
			if (dataset.maxDriveWays != null) {
				Set<String> junctions = new HashSet<>();
				for (Place p : places) {
					if (isJunction(p.context())) {
						junctions.add(p.node());
					}
				}
				if (junctions.stream().anyMatch(j -> driveWays.getOrDefault(j, 0) >= dataset.maxDriveWays)) {
					return false;
				}
				junctions.forEach(j -> driveWays.merge(j, 1, Integer::sum));
			}
			write(start, end, leftSide, TurnLanesContext.route(ctx), places);
			return true;
		}

		void write(LatLon start, LatLon end, boolean leftSide, String route, List<Place> places) {
			Trip trip = new Trip(dataset.id, num + 1, System.currentTimeMillis(), latLon(start), latLon(end), leftSide, obf,
					route);
			List<Step> steps = new ArrayList<>();
			for (Place p : places) {
				steps.add(new Step(0, dataset.id, trip.num(), steps.size() + 1, p.inWay(), p.outWay(), p.node(),
						GSON.toJson(p.context())));
			}
			insert(trip, steps);
		}

		/** a trip of another dataset with its steps */
		void copy(Trip t, List<Step> steps) {
			insert(new Trip(dataset.id, num + 1, System.currentTimeMillis(), t.start(), t.end(), t.leftSide(), t.obf(), t.route()),
					steps.stream().map(s -> new Step(0, dataset.id, num + 1, s.num(), s.inWay(), s.outWay(), s.node(),
							s.context())).toList());
		}

		private void insert(Trip trip, List<Step> steps) {
			tx.executeWithoutResult(s -> datasets.insertTrip(trip, steps));
			num++;
		}

		/** there are other roads, if only ones that can not be entered, and one of all is of the level asked or higher */
		private boolean isJunction(JsonObject c) {
			JsonArray attached = c.getAsJsonArray("attached");
			if (attached.size() == 0) {
				return false;
			}
			int level = dataset.level == null ? Integer.MAX_VALUE : GenerateTurnLanesTest.HIGHWAYS.indexOf(dataset.level);
			boolean big = TurnLanesRules.rank(c.getAsJsonObject("in")) <= level
					|| TurnLanesRules.rank(c.getAsJsonObject("out")) <= level;
			for (JsonElement a : attached) {
				big |= TurnLanesRules.rank(a.getAsJsonObject()) <= level;
			}
			return big;
		}
	}

	/** regions.ocbf beside the maps, else the one bundled with OsmAnd-java: it tells the side of the road */
	private static OsmandRegions regions(String folder) throws IOException {
		File file = new File(folder, OsmandRegions.REGIONS_OCBF);
		return new OsmandRegions(file.exists() ? file.getAbsolutePath() : null);
	}

	/** an entry of dataset.obfs */
	private static JsonObject describe(File obf) throws IOException {
		JsonObject j = new JsonObject();
		j.addProperty("name", obf.getName());
		j.addProperty("date", dateCreated(obf));
		try {
			MessageDigest sha = MessageDigest.getInstance("SHA-256");
			try (InputStream in = new DigestInputStream(Files.newInputStream(obf.toPath()), sha)) {
				byte[] buf = new byte[1 << 20];
				while (in.read(buf) >= 0) {
					// the digest is all that is needed
				}
			}
			j.addProperty("hash", HexFormat.of().formatHex(sha.digest()));
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException(e);
		}
		return j;
	}

	/** the day the map was made, as the map itself says */
	static String dateCreated(File obf) throws IOException {
		BinaryMapIndexReader reader = new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
		try {
			return new SimpleDateFormat("yyyy-MM-dd HH:mm", Locale.ROOT).format(new Date(reader.getDateCreated()));
		} finally {
			reader.close();
		}
	}
}
