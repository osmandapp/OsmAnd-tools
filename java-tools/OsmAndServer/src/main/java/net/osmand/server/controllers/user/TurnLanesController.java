package net.osmand.server.controllers.user;

import java.io.IOException;
import java.security.Principal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

import net.osmand.server.api.turnlanes.TurnLanesAssessmentService;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.AssessmentRequest;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Card;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Cause;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Decision;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.Label;
import net.osmand.server.api.turnlanes.TurnLanesAssessmentService.View;
import net.osmand.server.api.turnlanes.TurnLanesBuilds;
import net.osmand.server.api.turnlanes.TurnLanesGenService;
import net.osmand.server.api.turnlanes.TurnLanesGenService.ChangedMap;
import net.osmand.server.api.turnlanes.TurnLanesGenService.DatasetRequest;
import net.osmand.server.api.turnlanes.TurnLanesGenService.ObfFile;
import net.osmand.server.api.turnlanes.TurnLanesGenService.ObfTrips;
import net.osmand.server.api.turnlanes.TurnLanesGenService.TripSteps;
import net.osmand.server.api.turnlanes.TurnLanesRules;
import net.osmand.server.api.turnlanes.TurnLanesRunService;
import net.osmand.server.api.turnlanes.TurnLanesRunService.Collisions;
import net.osmand.server.api.turnlanes.TurnLanesRunService.RunRequest;
import net.osmand.server.api.turnlanes.TurnLanesRunService.StepChecks;
import net.osmand.server.api.turnlanes.TurnLanesRunService.TripResults;
import net.osmand.server.api.turnlanes.TurnLanesSuspect;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Assessment;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.LostTrip;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.Dataset;
import net.osmand.server.api.turnlanes.repo.TurnLanesDatasetRepository.TripRow;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckGroup;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckRows;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.CheckTrip;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.Run;
import net.osmand.server.api.turnlanes.repo.TurnLanesRunRepository.RunTrip;
import net.osmand.tester.GenerateTurnLanesTest;

/**
 * Datasets, their runs on builds, and assessments of a fix A -> B. A wrong request is 400, one the data does not
 * allow is 409, both with {message}.
 */
@Controller
@RequestMapping(path = "/admin/turn-lanes", produces = MediaType.APPLICATION_JSON_VALUE)
public class TurnLanesController {

	private static final int MAX_PAGE = 5000;

	@Autowired
	private TurnLanesGenService gen;

	@Autowired
	private TurnLanesRunService runs;

	@Autowired
	private TurnLanesAssessmentService assessments;

	@Autowired
	private TurnLanesBuilds builds;

	@ExceptionHandler(IllegalArgumentException.class)
	@ResponseBody
	public ResponseEntity<Map<String, String>> badRequest(IllegalArgumentException e) {
		return error(HttpStatus.BAD_REQUEST, e);
	}

	@ExceptionHandler(IllegalStateException.class)
	@ResponseBody
	public ResponseEntity<Map<String, String>> conflict(IllegalStateException e) {
		return error(HttpStatus.CONFLICT, e);
	}

	private static ResponseEntity<Map<String, String>> error(HttpStatus status, Exception e) {
		return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON)
				.body(Map.of("message", String.valueOf(e.getMessage())));
	}

	@GetMapping(produces = MediaType.TEXT_HTML_VALUE)
	public String index() {
		return "admin/turn-lanes";
	}

	/** what the forms offer, and the titles of the rules and the classes */
	@GetMapping("/defaults")
	@ResponseBody
	public Map<String, Object> defaults() {
		GenerateTurnLanesTest.Options options = new GenerateTurnLanesTest.Options();
		Map<String, Object> m = new LinkedHashMap<>();
		m.put("obfFolder", gen.getDefaultObfFolder());
		m.put("limitTrips", TurnLanesGenService.LIMIT_TRIPS);
		m.put("profile", options.profile);
		m.put("minKm", options.minKm);
		m.put("maxKm", options.maxKm);
		m.put("levels", GenerateTurnLanesTest.HIGHWAYS);
		String[] own = runs.serverBuild();
		m.put("branch", own[0]);
		m.put("commit", own[1]);
		m.put("rulesVer", TurnLanesRules.VERSION);
		m.put("rules", TurnLanesRules.RULES);
		m.put("classes", TurnLanesRules.CLASSES);
		m.put("suspects", TurnLanesSuspect.CHECKS);
		return m;
	}

	@GetMapping("/obfs")
	@ResponseBody
	public List<ObfFile> obfs(@RequestParam String folder, @RequestParam(required = false) String prefixes) {
		return gen.listObfs(folder, prefixes);
	}

	// ---------------------------------------------------------------- datasets

	@GetMapping("/datasets")
	@ResponseBody
	public List<Dataset> datasets() {
		return gen.list();
	}

	@PostMapping("/datasets")
	@ResponseBody
	public Dataset createDataset(@RequestBody DatasetRequest req) {
		return gen.create(req);
	}

	@GetMapping("/datasets/{id}")
	@ResponseBody
	public Dataset dataset(@PathVariable long id) {
		return gen.getDataset(id);
	}

	public record DatasetUpdate(String name, String labels) {
	}

	@PutMapping("/datasets/{id}")
	@ResponseBody
	public Dataset updateDataset(@PathVariable long id, @RequestBody DatasetUpdate req) {
		return gen.update(id, req.name(), req.labels());
	}

	@DeleteMapping("/datasets/{id}")
	@ResponseBody
	public void deleteDataset(@PathVariable long id) {
		gen.delete(id);
	}

	@PostMapping("/datasets/{id}/cancel")
	@ResponseBody
	public void cancelDataset(@PathVariable long id) {
		cancelled(gen.cancel(id), "Dataset " + id);
	}

	@GetMapping("/datasets/{id}/trips")
	@ResponseBody
	public List<TripRow> trips(@PathVariable long id, @RequestParam(required = false) String obf,
	                           @RequestParam(required = false) String sort,
	                           @RequestParam(defaultValue = "false") boolean desc,
	                           @RequestParam(defaultValue = "0") int offset,
	                           @RequestParam(defaultValue = "500") int limit) {
		return gen.trips(id, obf, sort, desc, offset, page(limit));
	}

	/** the maps of a dataset with how many trips are of each */
	@GetMapping("/datasets/{id}/obfs")
	@ResponseBody
	public List<ObfTrips> datasetObfs(@PathVariable long id) {
		return gen.obfs(id);
	}

	/** the maps that are other ones now: a run needs a new version of the dataset then */
	@GetMapping("/datasets/{id}/changed-maps")
	@ResponseBody
	public List<ChangedMap> changedMaps(@PathVariable long id) throws IOException {
		return TurnLanesGenService.changedMaps(gen.getDataset(id));
	}

	@GetMapping("/datasets/{id}/trips/{num}")
	@ResponseBody
	public TripSteps trip(@PathVariable long id, @PathVariable int num) {
		return gen.trip(id, num);
	}

	// ---------------------------------------------------------------- runs

	/** what a dataset can be driven by: the night builds there are, and the ones in the cache, the local among them */
	@GetMapping("/builds")
	@ResponseBody
	public Map<String, Object> builds() {
		Map<String, Object> m = new LinkedHashMap<>();
		m.put("latest", TurnLanesBuilds.LATEST);
		// where a night build comes from, %s its name, for the page to say before it is downloaded
		m.put("latestUrl", TurnLanesBuilds.LATEST_URL);
		m.put("dailyUrl", TurnLanesBuilds.DAILY_URL);
		try {
			m.put("daily", builds.dailyBuilds());
		} catch (IOException e) {
			m.put("daily", List.of());
			m.put("dailyError", String.valueOf(e.getMessage()));
		}
		m.put("cached", builds.cached());
		// how to make a local build, for the page to tell
		try {
			m.put("localScript", builds.localBuildScript().getAbsolutePath());
		} catch (IOException e) {
			m.put("localScriptError", String.valueOf(e.getMessage()));
		}
		return m;
	}

	@GetMapping("/runs")
	@ResponseBody
	public List<Run> runs(@RequestParam(required = false) Long dataset) {
		return runs.list(dataset);
	}

	@PostMapping("/runs")
	@ResponseBody
	public Run createRun(@RequestBody RunRequest req) throws IOException {
		return runs.create(req);
	}

	@GetMapping("/runs/{id}")
	@ResponseBody
	public Run run(@PathVariable long id) {
		return runs.getRun(id);
	}

	@DeleteMapping("/runs/{id}")
	@ResponseBody
	public void deleteRun(@PathVariable long id) {
		runs.delete(id);
	}

	@PostMapping("/runs/{id}/cancel")
	@ResponseBody
	public void cancelRun(@PathVariable long id) {
		cancelled(runs.cancel(id), "Run " + id);
	}

	/** finds the collisions of a run anew, see TurnLanesCollisions */
	@PostMapping("/runs/{id}/check")
	@ResponseBody
	public void checkRun(@PathVariable long id) {
		runs.check(id);
	}

	@GetMapping("/runs/{id}/collisions")
	@ResponseBody
	public Collisions runCollisions(@PathVariable long id) {
		return runs.collisions(id);
	}

	/** data: of the data of the dataset, else of the answers of the run; by place and road out */
	@GetMapping("/runs/{id}/collisions/groups")
	@ResponseBody
	public List<CheckGroup> runCollisionGroups(@PathVariable long id, @RequestParam(defaultValue = "false") boolean data,
	                                           @RequestParam(required = false) String code,
	                                           @RequestParam(required = false) String level,
	                                           @RequestParam(required = false) String stage,
	                                           @RequestParam(required = false) Boolean leftSide,
	                                           @RequestParam(defaultValue = "0") int offset,
	                                           @RequestParam(defaultValue = "500") int limit) {
		return runs.collisions(id, data, code, level, stage, leftSide, offset, page(limit));
	}

	/** all the trips of the group that the collision of a code and lane at a step is in */
	@GetMapping("/runs/{id}/collisions/trips")
	@ResponseBody
	public List<CheckTrip> runCollisionTrips(@PathVariable long id, @RequestParam(defaultValue = "false") boolean data,
	                                         @RequestParam long step, @RequestParam String code,
	                                         @RequestParam(required = false) Integer lane) {
		return runs.collisionTrips(id, data, step, code, lane);
	}

	/** the number of the groups: all, and the ones of the filters with their collisions */
	@GetMapping("/runs/{id}/collisions/groups/count")
	@ResponseBody
	public CheckRows runCollisionRows(@PathVariable long id, @RequestParam(defaultValue = "false") boolean data,
	                                  @RequestParam(required = false) String code,
	                                  @RequestParam(required = false) String level,
	                                  @RequestParam(required = false) String stage,
	                                  @RequestParam(required = false) Boolean leftSide) {
		return runs.collisionRows(id, data, code, level, stage, leftSide);
	}

	/** the collisions at a step: of the run, of the data, and what the model sees there */
	@GetMapping("/steps/{stepId}/checks")
	@ResponseBody
	public StepChecks stepChecks(@PathVariable long stepId, @RequestParam(required = false) Long run) {
		return runs.checks(run, stepId);
	}

	@GetMapping("/runs/{id}/trips")
	@ResponseBody
	public List<RunTrip> runTrips(@PathVariable long id, @RequestParam(defaultValue = "false") boolean rerouted,
	                              @RequestParam(defaultValue = "false") boolean ownDiffers,
	                              @RequestParam(required = false) String sort,
	                              @RequestParam(defaultValue = "false") boolean desc,
	                              @RequestParam(defaultValue = "0") int offset,
	                              @RequestParam(defaultValue = "500") int limit) {
		return runs.trips(id, rerouted, ownDiffers, sort, desc, offset, page(limit));
	}

	@GetMapping("/runs/{id}/trips/{num}")
	@ResponseBody
	public TripResults runTrip(@PathVariable long id, @PathVariable int num) {
		return runs.trip(id, num);
	}

	// ---------------------------------------------------------------- assessments

	@GetMapping("/assessments")
	@ResponseBody
	public List<Assessment> assessments() {
		return assessments.list();
	}

	@PostMapping("/assessments")
	@ResponseBody
	public View createAssessment(@RequestBody AssessmentRequest req) {
		return assessments.create(req.runA, req.runB);
	}

	/** under the newest rules the pair was assessed with when no version is given */
	@GetMapping("/assessments/{a}/{b}")
	@ResponseBody
	public View assessment(@PathVariable long a, @PathVariable long b,
	                       @RequestParam(required = false) Integer rulesVer) {
		return assessments.open(a, b, rulesVer);
	}

	@PutMapping("/assessments/{a}/{b}")
	@ResponseBody
	public View decide(@PathVariable long a, @PathVariable long b, @RequestBody Decision decision, Principal user) {
		return assessments.decide(a, b, decision, userOf(user));
	}

	@DeleteMapping("/assessments/{a}/{b}")
	@ResponseBody
	public void deleteAssessment(@PathVariable long a, @PathVariable long b,
	                             @RequestParam(required = false) Integer rulesVer) {
		assessments.delete(a, b, rulesVer);
	}

	/** n more diffs to mark */
	@PostMapping("/assessments/{a}/{b}/extend")
	@ResponseBody
	public View extend(@PathVariable long a, @PathVariable long b, @RequestParam(defaultValue = "10") int n) {
		return assessments.extend(a, b, n);
	}

	@GetMapping("/assessments/{a}/{b}/diffs")
	@ResponseBody
	public List<Diff> diffs(@PathVariable long a, @PathVariable long b,
	                        @RequestParam(required = false) Integer rulesVer) {
		return assessments.diffs(a, b, rulesVer);
	}

	/** the diffs by where they begin: a guess by the traces */
	@GetMapping("/assessments/{a}/{b}/causes")
	@ResponseBody
	public List<Cause> causes(@PathVariable long a, @PathVariable long b,
	                          @RequestParam(required = false) Integer rulesVer) {
		return assessments.causes(a, b, rulesVer);
	}

	/** the trips a build lost: in no diff */
	@GetMapping("/assessments/{a}/{b}/lost")
	@ResponseBody
	public List<LostTrip> lost(@PathVariable long a, @PathVariable long b) {
		return assessments.lost(a, b);
	}

	/** step: the id of the one of its steps to show it at, the one it is classed by when not given */
	@GetMapping("/diffs/{id}")
	@ResponseBody
	public Card diff(@PathVariable long id, @RequestParam(required = false) Long step) {
		return assessments.card(id, step);
	}

	@PutMapping("/diffs/{id}")
	@ResponseBody
	public Card label(@PathVariable long id, @RequestParam(required = false) Long step, @RequestBody Label label,
	                  Principal user) {
		return assessments.label(id, step, label, userOf(user));
	}

	private static void cancelled(boolean active, String what) {
		if (!active) {
			throw new IllegalStateException(what + " is not running");
		}
	}

	private static int page(int limit) {
		return Math.min(Math.max(limit, 1), MAX_PAGE);
	}

	private static String userOf(Principal p) {
		return p == null ? null : p.getName();
	}
}
