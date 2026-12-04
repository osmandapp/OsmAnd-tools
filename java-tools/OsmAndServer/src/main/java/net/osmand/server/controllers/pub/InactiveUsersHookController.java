package net.osmand.server.controllers.pub;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import jakarta.servlet.http.HttpServletResponse;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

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
	private static final long PROGRESS_INTERVAL_MS = 20_000;
	private static final Pattern ID_LIST = Pattern.compile("\\d+(,\\d+)*");

	@Autowired
	private OperationService operationService;

	@Autowired
	private NotifyInactiveUsersOperation operation;

	@Autowired
	private ObjectMapper mapper;

	@Value("${" + TOKEN_ENV + ":}")
	private String token;

	@PostMapping(path = "/internal/inactive-users/tick")
	public void tick(@RequestHeader(value = TOKEN_HEADER, required = false) String key,
			@RequestParam(value = NotifyInactiveUsersOperation.PARAM_THREADS, required = false) Integer threads,
			HttpServletResponse response) throws IOException, InterruptedException {
		response.setContentType(MediaType.TEXT_PLAIN_VALUE + ";charset=UTF-8");
		if (token.isBlank()) {
			reply(response, HttpStatus.SERVICE_UNAVAILABLE, "FAILED " + TOKEN_ENV + " is not set");
			return;
		}
		if (key == null || !MessageDigest.isEqual(token.getBytes(StandardCharsets.UTF_8),
				key.getBytes(StandardCharsets.UTF_8))) {
			reply(response, HttpStatus.UNAUTHORIZED, "FAILED wrong token");
			return;
		}
		NextStep next = operation.nextStep();
		if (!next.isDue()) {
			reply(response, HttpStatus.OK, "SUCCESS nothing today, next step " + next.step() + " on " + next.date());
			return;
		}
		RunItem run;
		try {
			run = operationService.startRun(hookJob().id(), new RunRequest(runParams(threads)));
		} catch (IllegalStateException e) {
			String running = operationService.getRunningRun()
					.map(r -> r.operationName() + " (run " + r.id() + ")").orElse("another operation");
			reply(response, HttpStatus.CONFLICT, "FAILED not started, running: " + running);
			return;
		}
		streamRun(run, next, response.getOutputStream());
	}

	private void streamRun(RunItem run, NextStep next, OutputStream out) throws IOException, InterruptedException {
		try {
			print(out, "Started run " + run.id() + ": " + next.step() + " due " + next.date());
			while (!operationService.awaitRunEnd(run.id(), PROGRESS_INTERVAL_MS)) {
				print(out, progress(run.id()));
			}
		} catch (IOException e) {
			operationService.cancelRun(run.id());
			return;
		}
		RunItem done = operationService.getRun(run.id()).orElse(null);
		if (done == null) {
			print(out, "FAILED run " + run.id() + " was deleted");
			return;
		}
		String summary = done.resultJson() == null ? null : summary(done.resultJson());
		if (summary != null) {
			print(out, summary);
		}
		if (done.errorText() != null) {
			print(out, done.errorText());
		}
		print(out, done.status() + " run " + done.id());
	}

	private String progress(long runId) {
		return operationService.getRunContext(runId)
				.map(c -> c.getProgressText() != null ? c.getProgressText()
						: "processed " + c.getProcessed() + "/" + c.getTotal())
				.orElse("running");
	}

	private String summary(String resultJson) throws JsonProcessingException {
		Map<String, Object> result = mapper.readValue(resultJson, new TypeReference<>() {});
		result.values().removeIf(value -> value instanceof List<?>
				|| value instanceof String s && ID_LIST.matcher(s).matches());
		return mapper.writeValueAsString(result);
	}

	private static Map<String, Object> runParams(Integer threads) {
		Map<String, Object> params = new HashMap<>();
		params.put(NotifyInactiveUsersOperation.PARAM_TEST_RUN, false);
		params.put(NotifyInactiveUsersOperation.PARAM_DELETE_UNDELIVERED, false);
		params.put(NotifyInactiveUsersOperation.PARAM_USER_ID, null);
		params.put(NotifyInactiveUsersOperation.PARAM_USERS_FROM, null);
		params.put(NotifyInactiveUsersOperation.PARAM_USERS_PERCENT, null);
		if (threads != null) {
			params.put(NotifyInactiveUsersOperation.PARAM_THREADS, threads);
		}
		return params;
	}

	private static void reply(HttpServletResponse response, HttpStatus status, String line) throws IOException {
		response.setStatus(status.value());
		print(response.getOutputStream(), line);
	}

	private static void print(OutputStream out, String line) throws IOException {
		out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
		out.flush();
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
