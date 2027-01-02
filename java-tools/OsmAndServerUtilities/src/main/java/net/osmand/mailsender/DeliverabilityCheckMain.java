package net.osmand.mailsender;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import net.osmand.MainUtilities.CommandLineOpts;
import net.osmand.mailsender.DeliverabilityHeaders.Verdict;

public class DeliverabilityCheckMain {

	static final Duration HTTP_TIMEOUT = Duration.ofSeconds(60);
	static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(HTTP_TIMEOUT).build();

	private static final Log LOG = LogFactory.getLog(DeliverabilityCheckMain.class);
	private static final File CSV = new File(SeedMailbox.HOME, "results.csv");
	private static final String REGISTER_URL = "https://osmand.net/userdata/user-register";
	private static final long WAIT_MS = TimeUnit.MINUTES.toMillis(10);
	private static final long POLL_MS = TimeUnit.SECONDS.toMillis(30);
	private static final long CLOCK_SKEW_MS = TimeUnit.MINUTES.toMillis(1);
	private static final long NO_SEND_WINDOW_MS = TimeUnit.HOURS.toMillis(1);
	private static final String[] CSV_HEADER = {"checked_at", "provider", "mailbox", "folder", "received_at", "delay_s",
			"subject", "spf", "dkim", "dkim_domain", "dmarc", "compauth", "scl", "scl_delivery", "dest", "engine",
			"mail_from", "result", "notes"};
	private static final String USAGE = """
			Usage: check-deliverability --seeds=a@gmail.com,b@hotmail.com [--send]
			       check-deliverability --login=a@gmail.com
			  --seeds  Seed mailboxes to check
			  --send   Request a code for each mailbox and wait for it (default: only check emails of the last hour)
			  --login  Sign in to one seed mailbox once and save its token
			Files in %s: %s, %s, tokens, %s
			""".formatted(SeedMailbox.HOME, GmailSeedMailbox.CLIENT_SECRET.getName(),
			OutlookSeedMailbox.CLIENT_ID.getName(), CSV.getName());

	public static void main(String[] args) throws Exception {
		CommandLineOpts opts = new CommandLineOpts(args);
		String login = EmailSenderTemplate.trimLowerCaseEmail(opts.getOpt("--login"));
		if (login != null) {
			SeedMailbox.login(login);
			return;
		}
		List<String> seeds = Arrays.stream(opts.getOrDefault("--seeds", "").split(","))
				.map(EmailSenderTemplate::trimLowerCaseEmail).filter(s -> !s.isEmpty()).toList();
		if (seeds.isEmpty()) {
			throw new IllegalArgumentException(USAGE);
		}
		long checkedAt = System.currentTimeMillis();
		List<Row> rows = run(seeds, opts.getBoolean("--send"));
		appendCsv(checkedAt, rows);
		boolean failed = false;
		for (Row row : rows) {
			LOG.info(row.summary());
			failed |= DeliverabilityHeaders.RESULT_FAIL.equals(row.result());
		}
		LOG.info("Results appended to " + CSV.getAbsolutePath());
		if (failed) {
			System.exit(1);
		}
	}

	private static List<Row> run(List<String> seeds, boolean send) throws InterruptedException {
		List<Row> rows = new ArrayList<>();
		long started = System.currentTimeMillis();
		long since = started - (send ? CLOCK_SKEW_MS : NO_SEND_WINDOW_MS);
		Map<SeedMailbox, Long> sentAt = new LinkedHashMap<>();
		for (String address : seeds) {
			try {
				SeedMailbox mailbox = SeedMailbox.open(address);
				sentAt.put(mailbox, send ? requestCode(address) : null);
			} catch (Exception e) {
				rows.add(Row.error(SeedMailbox.providerOf(address), address, message(e)));
			}
		}
		// without a requested code nothing new is expected, so the mailboxes are checked once
		long deadline = send ? started + WAIT_MS : started;
		for (Map.Entry<SeedMailbox, Long> entry : sentAt.entrySet()) {
			rows.addAll(waitForMessages(entry.getKey(), since, entry.getValue(), deadline));
		}
		return rows;
	}

	private static List<Row> waitForMessages(SeedMailbox mailbox, long since, Long sentAt, long deadline)
			throws InterruptedException {
		String noEmail = "no email from " + DeliverabilityHeaders.FROM_DOMAIN + " since " + time(since);
		while (true) {
			String error = noEmail;
			try {
				List<SeedMailbox.SeedMessage> messages = mailbox.findMessages(since);
				if (!messages.isEmpty()) {
					return messages.stream().map(message -> Row.of(mailbox, message, sentAt)).toList();
				}
			} catch (IOException | RuntimeException e) {
				error = message(e);
				LOG.warn(mailbox.address() + ": " + error);
			}
			if (System.currentTimeMillis() >= deadline) {
				return List.of(Row.error(mailbox.provider(), mailbox.address(), error));
			}
			Thread.sleep(POLL_MS);
		}
	}

	private static long requestCode(String address) throws IOException, InterruptedException {
		long sent = System.currentTimeMillis();
		int status = postForm(REGISTER_URL, Map.of("email", address, "login", "true")).statusCode();
		if (status != 200) {
			throw new IOException("user-register returned " + status);
		}
		return sent;
	}

	static HttpResponse<String> postForm(String url, Map<String, String> form)
			throws IOException, InterruptedException {
		HttpRequest request = HttpRequest.newBuilder(URI.create(url))
				.timeout(HTTP_TIMEOUT)
				.header("Content-Type", "application/x-www-form-urlencoded")
				.POST(HttpRequest.BodyPublishers.ofString(query(form)))
				.build();
		return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
	}

	static String query(Map<String, String> params) {
		StringJoiner joiner = new StringJoiner("&");
		params.forEach((key, value) -> joiner.add(key + "=" + encode(value)));
		return joiner.toString();
	}

	private static String encode(String value) {
		return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
	}

	private static String message(Exception e) {
		return e.getMessage() != null ? e.getMessage() : e.toString();
	}

	private static void appendCsv(long checkedAt, List<Row> rows) throws IOException {
		Files.createDirectories(SeedMailbox.HOME.toPath());
		CSVFormat format = CSVFormat.DEFAULT.builder().setHeader(CSV_HEADER)
				.setSkipHeaderRecord(CSV.length() > 0).build();
		try (CSVPrinter printer = new CSVPrinter(Files.newBufferedWriter(CSV.toPath(), StandardCharsets.UTF_8,
				StandardOpenOption.CREATE, StandardOpenOption.APPEND), format)) {
			for (Row row : rows) {
				printer.printRecord(row.csv(checkedAt));
			}
		}
	}

	static String time(Long millis) {
		return millis == null ? "" : Instant.ofEpochMilli(millis).truncatedTo(ChronoUnit.SECONDS).toString();
	}

	record Row(String provider, String mailbox, String folder, Long receivedMillis, Long delaySeconds, String subject,
	           Verdict verdict, String result, String notes) {

		static Row error(String provider, String mailbox, String note) {
			return new Row(provider, mailbox, null, null, null, null, null, DeliverabilityHeaders.RESULT_FAIL, note);
		}

		static Row of(SeedMailbox mailbox, SeedMailbox.SeedMessage message, Long sentAt) {
			Verdict verdict = DeliverabilityHeaders.evaluate(message, mailbox instanceof OutlookSeedMailbox);
			Long delay = sentAt == null ? null : Math.max(0, (message.receivedMillis() - sentAt) / 1000);
			List<String> notes = new ArrayList<>(verdict.problems());
			notes.addAll(verdict.warnings());
			return new Row(mailbox.provider(), mailbox.address(), message.folder(), message.receivedMillis(), delay,
					message.subject(), verdict, verdict.result(), String.join("; ", notes));
		}

		List<String> csv(long checkedAt) {
			return Arrays.asList(time(checkedAt), provider, mailbox, Objects.toString(folder, ""),
					time(receivedMillis), Objects.toString(delaySeconds, ""), Objects.toString(subject, ""),
					check(Verdict::spf), check(Verdict::dkim), check(Verdict::dkimDomain), check(Verdict::dmarc),
					check(Verdict::compauth), check(Verdict::scl), check(Verdict::deliveryScl), check(Verdict::dest),
					check(Verdict::engine), check(Verdict::mailFrom), result, notes);
		}

		private String check(Function<Verdict, Object> field) {
			return verdict == null ? "" : Objects.toString(field.apply(verdict), "");
		}

		String summary() {
			return result + " " + mailbox + (folder == null ? "" : " " + folder)
					+ (notes.isEmpty() ? "" : ": " + notes);
		}
	}
}
