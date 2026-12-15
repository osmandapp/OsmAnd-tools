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
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.data.LatLon;
import net.osmand.map.OsmandRegions;
import net.osmand.router.RouteSegmentResult;
import net.osmand.router.RoutingContext;
import net.osmand.server.api.turnlanes.TurnLanesContext.Place;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Dataset;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Status;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Step;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Trip;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.TripRow;
import net.osmand.tester.GenerateTurnLanesTest;
import net.osmand.util.Algorithms;

/**
 * Stage 1: a dataset, trips between random buildings of the maps, and every step of them with the facts of its place.
 * The steps are written once; what the builds say there comes from {@link TurnLanesRunService}.
 */
@Service
public class TurnLanesGenService extends TurnLanesBaseService {

	public static final int LIMIT_TRIPS = 400;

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
	}

	public record ObfFile(String name, long size) {
	}

	/** the trips of a dataset of one map, date: when the map was made */
	public record ObfTrips(String name, String date, int trips, int steps) {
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
		return skipped.isEmpty() ? null : skipped;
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
			Trip trip = new Trip(dataset.id, num + 1, System.currentTimeMillis(), latLon(start), latLon(end), leftSide, obf,
					TurnLanesContext.route(ctx));
			List<Step> steps = new ArrayList<>();
			for (Place p : places) {
				steps.add(new Step(0, dataset.id, trip.num(), steps.size() + 1, p.inWay(), p.outWay(), p.node(),
						GSON.toJson(p.context())));
			}
			tx.executeWithoutResult(s -> datasets.insertTrip(trip, steps));
			num++;
			return true;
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
