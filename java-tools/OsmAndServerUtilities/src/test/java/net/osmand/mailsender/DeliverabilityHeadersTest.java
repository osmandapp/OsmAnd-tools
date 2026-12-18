package net.osmand.mailsender;

import org.junit.Test;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class DeliverabilityHeadersTest {

	private static final String HOTMAIL_AUTH = "spf=pass (sender IP is 203.0.113.1) smtp.mailfrom=em5498.osmand.net;"
			+ " dkim=pass header.d=osmand.net; dmarc=pass action=none header.from=osmand.net; compauth=pass reason=100";
	private static final String X_MESSAGE_DELIVERY_WITH_SCL_3 = "Vj0xLjE7dXM9MDtsPTA7YT0wO0Q9MTtHRD0xO1NDTD0z";

	@Test
	public void hotmailSampleOfTheIssueIsGreyZone() {
		DeliverabilityHeaders.Verdict v = DeliverabilityHeaders.evaluate(message("inbox",
				"Authentication-Results", HOTMAIL_AUTH,
				"X-MS-Exchange-Organization-SCL", "1",
				"X-Microsoft-Antispam-Mailbox-Delivery", "ucf:0;jmr:0;ex:0;auth:1;dest:I;",
				"X-Message-Delivery", X_MESSAGE_DELIVERY_WITH_SCL_3), true);

		assertEquals("pass", v.spf());
		assertEquals("pass", v.dkim());
		assertEquals("osmand.net", v.dkimDomain());
		assertEquals("pass", v.dmarc());
		assertEquals("pass", v.compauth());
		assertEquals(DeliverabilityHeaders.ENGINE_SENDGRID, v.engine());
		assertEquals(Integer.valueOf(1), v.scl());
		assertEquals(Integer.valueOf(3), v.deliveryScl());
		assertEquals("I", v.dest());
		assertTrue(v.problems().isEmpty());
		assertEquals(List.of("X-Message-Delivery SCL 3"), v.warnings());
		assertEquals("WARN", v.result());
	}

	@Test
	public void hotmailJunkFails() {
		DeliverabilityHeaders.Verdict v = DeliverabilityHeaders.evaluate(message(OutlookSeedMailbox.FOLDER_JUNK,
				"Authentication-Results", HOTMAIL_AUTH,
				"X-MS-Exchange-Organization-SCL", "6",
				"X-Microsoft-Antispam-Mailbox-Delivery", "ucf:0;jmr:0;auth:1;dest:J;"), true);

		assertEquals(List.of("in junkemail", "SCL 6", "dest:J"), v.problems());
		assertEquals("FAIL", v.result());
	}

	@Test
	public void gmailUsesTheTopResultsAndTheAlignedSignature() {
		DeliverabilityHeaders.Verdict v = DeliverabilityHeaders.evaluate(message(GmailSeedMailbox.FOLDER_PROMOTIONS,
				"Authentication-Results", "mx.google.com;\r\n       dkim=pass header.i=@sendgrid.info header.s=smtpapi;"
						+ " dkim=pass header.i=@osmand.net header.s=s1 header.b=Ab/c+d=;\r\n       spf=pass (google.com:"
						+ " domain of bounces+1-a=gmail.com@em5498.osmand.net designates 203.0.113.1 as permitted sender)"
						+ " smtp.mailfrom=\"bounces+1-a=gmail.com@em5498.osmand.net\";\r\n"
						+ "       dmarc=pass (p=NONE sp=NONE dis=NONE) header.from=osmand.net",
				"Authentication-Results", "relay.example.org; spf=fail smtp.mailfrom=x@example.org"), false);

		assertEquals("pass", v.spf());
		assertEquals("osmand.net", v.dkimDomain());
		assertEquals("bounces+1-a=gmail.com@em5498.osmand.net", v.mailFrom());
		assertEquals(DeliverabilityHeaders.ENGINE_SENDGRID, v.engine());
		assertNull(v.compauth());
		assertTrue(v.problems().isEmpty());
		assertEquals(List.of("in promotions"), v.warnings());
	}

	@Test
	public void gmailSpamWithForeignSignatureFails() {
		DeliverabilityHeaders.Verdict v = DeliverabilityHeaders.evaluate(message(GmailSeedMailbox.FOLDER_SPAM,
				"Authentication-Results", "mx.google.com; dkim=pass header.d=dl2.example.org;"
						+ " spf=pass smtp.mailfrom=noreply@osmand.net; dmarc=fail (p=NONE) header.from=osmand.net"),
				false);

		assertEquals(DeliverabilityHeaders.ENGINE_SMTP, v.engine());
		assertEquals(List.of("in spam", "DMARC fail", "DKIM signed by dl2.example.org"), v.problems());
		assertEquals("FAIL", v.result());
	}

	@Test
	public void missingHeadersAreReported() {
		DeliverabilityHeaders.Verdict v = DeliverabilityHeaders.evaluate(message("inbox"), true);

		assertEquals(List.of("no Authentication-Results"), v.problems());
		assertEquals(List.of("no SCL headers"), v.warnings());
		assertNull(v.engine());
	}

	@Test
	public void deliverySclIgnoresBrokenValues() {
		assertEquals(Integer.valueOf(3), DeliverabilityHeaders.deliveryScl(" " + X_MESSAGE_DELIVERY_WITH_SCL_3 + " "));
		assertNull(DeliverabilityHeaders.deliveryScl("not base64 at all"));
		assertNull(DeliverabilityHeaders.deliveryScl(null));
	}

	@Test
	public void gmailFolderPrefersSpamThenCategoryThenInbox() {
		assertEquals("spam", GmailSeedMailbox.folder(Arrays.asList("SPAM", "CATEGORY_UPDATES")));
		assertEquals("promotions", GmailSeedMailbox.folder(Arrays.asList("INBOX", "CATEGORY_PROMOTIONS")));
		assertEquals("updates", GmailSeedMailbox.folder(Arrays.asList("INBOX", "CATEGORY_UPDATES", "UNREAD")));
		assertEquals("inbox", GmailSeedMailbox.folder(Arrays.asList("INBOX", "CATEGORY_PERSONAL")));
		assertEquals("other", GmailSeedMailbox.folder(null));
	}

	@Test
	public void ourDomainMatchesAddressesAndSubdomainsOnly() {
		assertTrue(DeliverabilityHeaders.isOurDomain("noreply@osmand.net"));
		assertTrue(DeliverabilityHeaders.isOurDomain("bounces@em5498.osmand.net"));
		assertTrue(DeliverabilityHeaders.isOurDomain("OsmAnd.net"));
		assertFalse(DeliverabilityHeaders.isOurDomain("noreply@notosmand.net"));
		assertFalse(DeliverabilityHeaders.isOurDomain("sendgrid.info"));
		assertFalse(DeliverabilityHeaders.isOurDomain(null));
	}

	private static SeedMailbox.SeedMessage message(String folder, String... headers) {
		Map<String, String> map = new LinkedHashMap<>();
		for (int i = 0; i < headers.length; i += 2) {
			SeedMailbox.addHeader(map, headers[i], headers[i + 1]);
		}
		return new SeedMailbox.SeedMessage(folder, 0, "", map);
	}
}
