package net.osmand.mailsender;

import net.osmand.util.Algorithms;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class DeliverabilityHeaders {

	static final String FROM_DOMAIN = "osmand.net";
	static final String ENGINE_SENDGRID = "SendGrid";
	static final String ENGINE_SMTP = "SMTP";
	static final String RESULT_FAIL = "FAIL";

	private static final String SENDGRID_MAIL_FROM = "em5498.osmand.net";
	private static final int SCL_GREY = 2;
	private static final int SCL_JUNK = 5;
	private static final int NO_SCL = Integer.MIN_VALUE;
	private static final Set<String> SPAM_FOLDERS = Set.of(GmailSeedMailbox.FOLDER_SPAM, GmailSeedMailbox.FOLDER_TRASH,
			OutlookSeedMailbox.FOLDER_JUNK);
	private static final Pattern SPF = Pattern.compile("\\bspf=([a-z]+)", Pattern.CASE_INSENSITIVE);
	private static final Pattern DMARC = Pattern.compile("\\bdmarc=([a-z]+)", Pattern.CASE_INSENSITIVE);
	private static final Pattern COMPAUTH = Pattern.compile("\\bcompauth=([a-z]+)", Pattern.CASE_INSENSITIVE);
	private static final Pattern MAIL_FROM = Pattern.compile("\\bsmtp\\.mailfrom=\"?([^\\s;\"]+)",
			Pattern.CASE_INSENSITIVE);
	private static final Pattern DKIM = Pattern.compile("\\bdkim=([a-z]+)([^;]*)", Pattern.CASE_INSENSITIVE);
	private static final Pattern DKIM_DOMAIN = Pattern.compile("\\bheader\\.(?:d=|i=[^@\\s;]*@)([^\\s;]+)",
			Pattern.CASE_INSENSITIVE);
	private static final Pattern DELIVERY_SCL = Pattern.compile("\\bSCL=(-?\\d+)");
	private static final Pattern DEST = Pattern.compile("\\bdest:([A-Z])");

	private DeliverabilityHeaders() {
	}

	record Verdict(String spf, String dkim, String dkimDomain, String dmarc, String compauth, String mailFrom,
	               String engine, Integer scl, Integer deliveryScl, String dest,
	               List<String> problems, List<String> warnings) {

		String result() {
			if (!problems.isEmpty()) {
				return RESULT_FAIL;
			}
			return warnings.isEmpty() ? "PASS" : "WARN";
		}
	}

	private record Dkim(String result, String domain) {
	}

	static Verdict evaluate(SeedMailbox.SeedMessage message, boolean microsoft) {
		String auth = message.header("Authentication-Results");
		String spf = find(SPF, auth);
		String dmarc = find(DMARC, auth);
		String compauth = find(COMPAUTH, auth);
		String mailFrom = find(MAIL_FROM, auth);
		Dkim dkim = dkim(auth);
		String engine = mailFrom == null ? null
				: mailFrom.toLowerCase().contains(SENDGRID_MAIL_FROM) ? ENGINE_SENDGRID : ENGINE_SMTP;
		Integer scl = scl(message.header("X-MS-Exchange-Organization-SCL"));
		Integer deliveryScl = deliveryScl(message.header("X-Message-Delivery"));
		String dest = find(DEST, message.header("X-Microsoft-Antispam-Mailbox-Delivery"));

		List<String> problems = new ArrayList<>();
		List<String> warnings = new ArrayList<>();
		if (SPAM_FOLDERS.contains(message.folder())) {
			problems.add("in " + message.folder());
		}
		if (GmailSeedMailbox.FOLDER_PROMOTIONS.equals(message.folder())) {
			warnings.add("in promotions");
		}
		if (auth == null) {
			problems.add("no Authentication-Results");
		} else {
			checkPass(problems, "SPF", spf);
			checkPass(problems, "DKIM", dkim.result());
			checkPass(problems, "DMARC", dmarc);
			if (compauth != null) {
				checkPass(problems, "compauth", compauth);
			}
			if (dkim.domain() != null && !isOurDomain(dkim.domain())) {
				problems.add("DKIM signed by " + dkim.domain());
			}
		}
		checkScl(problems, warnings, "SCL", scl);
		checkScl(problems, warnings, "X-Message-Delivery SCL", deliveryScl);
		if ("J".equals(dest)) {
			problems.add("dest:J");
		}
		if (microsoft && scl == null && deliveryScl == null) {
			warnings.add("no SCL headers");
		}
		return new Verdict(spf, dkim.result(), dkim.domain(), dmarc, compauth, mailFrom, engine, scl, deliveryScl,
				dest, problems, warnings);
	}

	static Integer deliveryScl(String xMessageDelivery) {
		if (xMessageDelivery == null) {
			return null;
		}
		try {
			byte[] decoded = Base64.getMimeDecoder().decode(xMessageDelivery.trim());
			return scl(find(DELIVERY_SCL, new String(decoded, StandardCharsets.UTF_8)));
		} catch (IllegalArgumentException e) {
			return null;
		}
	}

	static boolean isOurDomain(String addressOrHost) {
		String host = EmailSenderTemplate.trimLowerCaseEmail(addressOrHost);
		if (host == null) {
			return false;
		}
		host = host.substring(host.lastIndexOf('@') + 1);
		return host.equals(FROM_DOMAIN) || host.endsWith("." + FROM_DOMAIN);
	}

	private static Dkim dkim(String auth) {
		Dkim first = new Dkim(null, null);
		Matcher m = DKIM.matcher(auth == null ? "" : auth);
		while (m.find()) {
			Dkim dkim = new Dkim(m.group(1), find(DKIM_DOMAIN, m.group(2)));
			if (isOurDomain(dkim.domain())) {
				return dkim;
			}
			if (first.result() == null) {
				first = dkim;
			}
		}
		return first;
	}

	private static void checkPass(List<String> problems, String name, String value) {
		if (value == null) {
			problems.add(name + " missing");
		} else if (!"pass".equalsIgnoreCase(value)) {
			problems.add(name + " " + value);
		}
	}

	private static void checkScl(List<String> problems, List<String> warnings, String name, Integer value) {
		if (value == null) {
			return;
		}
		if (value >= SCL_JUNK) {
			problems.add(name + " " + value);
		} else if (value >= SCL_GREY) {
			warnings.add(name + " " + value);
		}
	}

	private static String find(Pattern pattern, String text) {
		if (text == null) {
			return null;
		}
		Matcher m = pattern.matcher(text);
		return m.find() ? m.group(1) : null;
	}

	private static Integer scl(String value) {
		int scl = Algorithms.parseIntSilently(Algorithms.trimIfNotNull(value), NO_SCL);
		return scl == NO_SCL ? null : scl;
	}
}
