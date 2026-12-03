package net.osmand.server.controllers.pub;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import net.osmand.server.api.operation.OperationRepository.JobItem;
import net.osmand.server.api.operation.OperationRepository.RunItem;
import net.osmand.server.api.operation.OperationService;
import net.osmand.server.api.operation.OperationService.JobRequest;
import net.osmand.server.api.operation.OperationService.RunRequest;
import net.osmand.server.api.operation.impl.NotifyInactiveUsersOperation;
import net.osmand.server.api.operation.impl.NotifyInactiveUsersOperation.NextStep;

@RestController
public class InactiveUsersHookController {

	private static final String TOKEN_HEADER = "X-Hook-Token";
	private static final String TOKEN_ENV = "INACTIVE_USERS_HOOK_TOKEN";
	private static final String JOB_NAME = "hook";

	@Autowired
	private OperationService operationService;

	@Autowired
	private NotifyInactiveUsersOperation operation;

	@Value("${" + TOKEN_ENV + ":}")
	private String token;

	@PostMapping(path = "/internal/inactive-users/tick", produces = MediaType.TEXT_PLAIN_VALUE)
	public ResponseEntity<String> tick(@RequestHeader(value = TOKEN_HEADER, required = false) String key) {
		if (token.isBlank()) {
			return reply(HttpStatus.SERVICE_UNAVAILABLE, List.of(TOKEN_ENV + " is not set"));
		}
		if (key == null || !MessageDigest.isEqual(token.getBytes(StandardCharsets.UTF_8),
				key.getBytes(StandardCharsets.UTF_8))) {
			return reply(HttpStatus.UNAUTHORIZED, List.of("Wrong token"));
		}
		JobItem job = hookJob();
		List<String> lines = new ArrayList<>();
		previousFailure(job).ifPresent(lines::add);
		HttpStatus status = lines.isEmpty() ? HttpStatus.OK : HttpStatus.INTERNAL_SERVER_ERROR;
		NextStep next = operation.nextStep();
		if (!next.isDue()) {
			lines.add("Nothing today, next step " + next.step() + " on " + next.date());
			return reply(status, lines);
		}
		try {
			RunItem run = operationService.startRun(job.id(), new RunRequest(runParams()));
			lines.add("Started run " + run.id() + ": " + next.step() + " due " + next.date());
			return reply(status, lines);
		} catch (IllegalStateException e) {
			String running = operationService.getRunningRun()
					.map(r -> r.operationName() + " (run " + r.id() + ")").orElse("another operation");
			lines.add("Not started, running: " + running);
			return reply(HttpStatus.CONFLICT, lines);
		}
	}

	private Optional<String> previousFailure(JobItem job) {
		return operationService.getLastRun(job.id())
				.filter(run -> "FAILED".equals(run.status()))
				.map(run -> "Previous run " + run.id() + " failed: "
						+ (run.errorText() == null ? "" : run.errorText().lines().findFirst().orElse("")));
	}

	private static Map<String, Object> runParams() {
		Map<String, Object> params = new HashMap<>();
		params.put(NotifyInactiveUsersOperation.PARAM_TEST_RUN, false);
		params.put(NotifyInactiveUsersOperation.PARAM_DELETE_UNDELIVERED, false);
		params.put(NotifyInactiveUsersOperation.PARAM_USER_ID, null);
		params.put(NotifyInactiveUsersOperation.PARAM_USERS_FROM, null);
		params.put(NotifyInactiveUsersOperation.PARAM_USERS_PERCENT, null);
		return params;
	}

	private static ResponseEntity<String> reply(HttpStatus status, List<String> lines) {
		return ResponseEntity.status(status).body(String.join("\n", lines) + "\n");
	}

	private synchronized JobItem hookJob() {
		String className = NotifyInactiveUsersOperation.class.getName();
		return operationService.getJobs().stream()
				.filter(job -> className.equals(job.className()) && JOB_NAME.equals(job.name()))
				.findFirst()
				.orElseGet(() -> operationService.createJob(new JobRequest(className, JOB_NAME,
						"Started daily by the Jenkins webhook", JOB_NAME, Map.of())));
	}
}
