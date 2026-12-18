package net.osmand.mailsender;

import com.google.api.client.auth.oauth2.Credential;
import com.google.api.client.extensions.java6.auth.oauth2.AuthorizationCodeInstalledApp;
import com.google.api.client.extensions.jetty.auth.oauth2.LocalServerReceiver;
import com.google.api.client.googleapis.auth.oauth2.GoogleAuthorizationCodeFlow;
import com.google.api.client.googleapis.auth.oauth2.GoogleClientSecrets;
import com.google.api.client.googleapis.javanet.GoogleNetHttpTransport;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.json.JsonFactory;
import com.google.api.client.json.jackson2.JacksonFactory;
import com.google.api.client.util.store.FileDataStoreFactory;
import com.google.api.services.gmail.Gmail;
import com.google.api.services.gmail.GmailScopes;
import com.google.api.services.gmail.model.ListMessagesResponse;
import com.google.api.services.gmail.model.Message;
import com.google.api.services.gmail.model.MessagePartHeader;

import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.io.Reader;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class GmailSeedMailbox implements SeedMailbox {

	static final String PROVIDER = "gmail";
	static final File CLIENT_SECRET = new File(HOME, "gmail-client-secret.json");
	static final String FOLDER_SPAM = "spam";
	static final String FOLDER_TRASH = "trash";
	static final String FOLDER_PROMOTIONS = "promotions";

	private static final String USER = "me";
	private static final String CREDENTIAL_ID = "seed";
	private static final long MAX_RESULTS = 20;
	private static final int OAUTH_PORT = 5000;
	private static final List<String> METADATA_HEADERS = List.of("Subject", "Authentication-Results");
	private static final String[][] FOLDER_LABELS = {
			{"SPAM", FOLDER_SPAM},
			{"TRASH", FOLDER_TRASH},
			{"CATEGORY_PROMOTIONS", FOLDER_PROMOTIONS},
			{"CATEGORY_SOCIAL", "social"},
			{"CATEGORY_UPDATES", "updates"},
			{"CATEGORY_FORUMS", "forums"},
			{"INBOX", "inbox"}};

	private final String address;
	private final Gmail gmail;

	private GmailSeedMailbox(String address, Gmail gmail) {
		this.address = address;
		this.gmail = gmail;
	}

	static GmailSeedMailbox open(String address) throws IOException, GeneralSecurityException {
		HttpTransport transport = GoogleNetHttpTransport.newTrustedTransport();
		Credential credential = flow(transport, address).loadCredential(CREDENTIAL_ID);
		if (credential == null) {
			throw new IllegalStateException("No Gmail token for " + address + ": run with --login=" + address);
		}
		return new GmailSeedMailbox(address, gmail(transport, credential));
	}

	static void login(String address) throws IOException, GeneralSecurityException {
		HttpTransport transport = GoogleNetHttpTransport.newTrustedTransport();
		GoogleAuthorizationCodeFlow flow = flow(transport, address);
		LocalServerReceiver receiver = new LocalServerReceiver.Builder().setHost("localhost").setPort(OAUTH_PORT).build();
		System.out.println("Sign in as " + address + " in the browser.");
		Credential credential = new AuthorizationCodeInstalledApp(flow, receiver).authorize(CREDENTIAL_ID);
		String actual = gmail(transport, credential).users().getProfile(USER).execute().getEmailAddress();
		if (!address.equalsIgnoreCase(actual)) {
			flow.getCredentialDataStore().delete(CREDENTIAL_ID);
			throw new IllegalStateException("Gmail token of " + address + " belongs to " + actual);
		}
		System.out.println("Gmail token saved for " + address);
	}

	@Override
	public String provider() {
		return PROVIDER;
	}

	@Override
	public String address() {
		return address;
	}

	@Override
	public List<SeedMessage> findMessages(long sinceMillis) throws IOException {
		ListMessagesResponse list = gmail.users().messages().list(USER)
				.setQ("from:" + DeliverabilityHeaders.FROM_DOMAIN + " after:" + sinceMillis / 1000)
				.setIncludeSpamTrash(true)
				.setMaxResults(MAX_RESULTS)
				.execute();
		List<SeedMessage> result = new ArrayList<>();
		if (list.getMessages() == null) {
			return result;
		}
		for (Message ref : list.getMessages()) {
			Message message = gmail.users().messages().get(USER, ref.getId())
					.setFormat("metadata")
					.setMetadataHeaders(METADATA_HEADERS)
					.execute();
			long received = message.getInternalDate() == null ? 0 : message.getInternalDate();
			if (received < sinceMillis) {
				continue;
			}
			Map<String, String> headers = headers(message);
			result.add(new SeedMessage(folder(message.getLabelIds()), received, headers.getOrDefault("subject", ""),
					headers));
		}
		return result;
	}

	static String folder(List<String> labelIds) {
		List<String> labels = labelIds == null ? Collections.emptyList() : labelIds;
		for (String[] folder : FOLDER_LABELS) {
			if (labels.contains(folder[0])) {
				return folder[1];
			}
		}
		return "other";
	}

	private static Map<String, String> headers(Message message) {
		Map<String, String> headers = new LinkedHashMap<>();
		if (message.getPayload() == null || message.getPayload().getHeaders() == null) {
			return headers;
		}
		for (MessagePartHeader header : message.getPayload().getHeaders()) {
			SeedMailbox.addHeader(headers, header.getName(), header.getValue());
		}
		return headers;
	}

	private static GoogleAuthorizationCodeFlow flow(HttpTransport transport, String address) throws IOException {
		if (!CLIENT_SECRET.exists()) {
			throw new IllegalStateException("Put the Google OAuth client (Desktop app) JSON into " + CLIENT_SECRET);
		}
		JsonFactory json = JacksonFactory.getDefaultInstance();
		GoogleClientSecrets secrets;
		try (Reader reader = new FileReader(CLIENT_SECRET)) {
			secrets = GoogleClientSecrets.load(json, reader);
		}
		File store = new File(HOME, PROVIDER + File.separator + address);
		return new GoogleAuthorizationCodeFlow.Builder(transport, json, secrets, List.of(GmailScopes.GMAIL_READONLY))
				.setDataStoreFactory(new FileDataStoreFactory(store))
				.setAccessType("offline")
				.setApprovalPrompt("force")
				.build();
	}

	private static Gmail gmail(HttpTransport transport, Credential credential) {
		return new Gmail.Builder(transport, JacksonFactory.getDefaultInstance(), credential)
				.setApplicationName("OsmAnd deliverability check")
				.build();
	}
}
