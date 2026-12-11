package net.osmand.mailsender;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;

interface SeedMailbox {

	File HOME = new File(System.getProperty("user.home"), ".osmand-deliverability");

	String provider();

	String address();

	List<SeedMessage> findMessages(long sinceMillis) throws IOException, InterruptedException;

	record SeedMessage(String folder, long receivedMillis, String subject, Map<String, String> headers) {

		String header(String name) {
			return headers.get(name.toLowerCase());
		}
	}

	static void addHeader(Map<String, String> headers, String name, String value) {
		headers.putIfAbsent(name.toLowerCase(), value);
	}

	static String providerOf(String address) {
		return isGmail(address) ? GmailSeedMailbox.PROVIDER : OutlookSeedMailbox.PROVIDER;
	}

	static SeedMailbox open(String address) throws Exception {
		return isGmail(address) ? GmailSeedMailbox.open(address) : OutlookSeedMailbox.open(address);
	}

	static void login(String address) throws Exception {
		if (isGmail(address)) {
			GmailSeedMailbox.login(address);
		} else {
			OutlookSeedMailbox.login(address);
		}
	}

	private static boolean isGmail(String address) {
		return address.endsWith("@gmail.com") || address.endsWith("@googlemail.com");
	}
}
