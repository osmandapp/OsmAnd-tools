package net.osmand.mailsender;

import org.json.JSONArray;
import org.json.JSONObject;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

class OutlookSeedMailbox implements SeedMailbox {

	static final String PROVIDER = "outlook";
	static final File CLIENT_ID = new File(HOME, "outlook-client-id.txt");
	static final String FOLDER_JUNK = "junkemail";

	private static final String AUTHORITY = "https://login.microsoftonline.com/consumers/oauth2/v2.0/";
	private static final String GRAPH = "https://graph.microsoft.com/v1.0/me/mailFolders/";
	private static final String SCOPE = "openid profile offline_access Mail.Read";
	private static final String SELECT = "subject,from,receivedDateTime,internetMessageHeaders";
	private static final List<String> FOLDERS = List.of("inbox", FOLDER_JUNK);
	private static final int PAGE_SIZE = 50;

	private final String address;
	private final String accessToken;

	private OutlookSeedMailbox(String address, String accessToken) {
		this.address = address;
		this.accessToken = accessToken;
	}

	static OutlookSeedMailbox open(String address) throws IOException, InterruptedException {
		String clientId = clientId();
		Path tokenFile = tokenFile(address);
		if (!Files.exists(tokenFile)) {
			throw new IllegalStateException("No Outlook token for " + address + ": run with --login=" + address);
		}
		HttpResponse<String> response = DeliverabilityCheckMain.postForm(AUTHORITY + "token", Map.of(
				"grant_type", "refresh_token",
				"client_id", clientId,
				"scope", SCOPE,
				"refresh_token", Files.readString(tokenFile).trim()));
		JSONObject token = new JSONObject(response.body());
		if (response.statusCode() != 200) {
			throw new IllegalStateException("Outlook token of " + address + " was not refreshed ("
					+ token.optString("error") + "): run with --login=" + address);
		}
		saveToken(tokenFile, address, token);
		return new OutlookSeedMailbox(address, token.getString("access_token"));
	}

	static void login(String address) throws IOException, InterruptedException {
		String clientId = clientId();
		HttpResponse<String> response = DeliverabilityCheckMain.postForm(AUTHORITY + "devicecode",
				Map.of("client_id", clientId, "scope", SCOPE));
		JSONObject device = new JSONObject(response.body());
		if (response.statusCode() != 200) {
			throw new IllegalStateException("Device code request failed: " + device.optString("error_description"));
		}
		System.out.println("Sign in as " + address + ". " + device.getString("message"));
		long interval = device.optLong("interval", 5);
		long deadline = System.currentTimeMillis() + device.getLong("expires_in") * 1000;
		while (System.currentTimeMillis() < deadline) {
			Thread.sleep(interval * 1000);
			response = DeliverabilityCheckMain.postForm(AUTHORITY + "token", Map.of(
					"grant_type", "urn:ietf:params:oauth:grant-type:device_code",
					"client_id", clientId,
					"device_code", device.getString("device_code")));
			JSONObject token = new JSONObject(response.body());
			if (response.statusCode() == 200) {
				saveToken(tokenFile(address), address, token);
				System.out.println("Outlook token saved for " + address);
				return;
			}
			String error = token.optString("error");
			if ("slow_down".equals(error)) {
				interval += 5;
			} else if (!"authorization_pending".equals(error)) {
				throw new IllegalStateException("Login failed: " + error + " " + token.optString("error_description"));
			}
		}
		throw new IllegalStateException("Login code expired, run --login again");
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
	public List<SeedMessage> findMessages(long sinceMillis) throws IOException, InterruptedException {
		String since = DeliverabilityCheckMain.time(sinceMillis);
		List<SeedMessage> result = new ArrayList<>();
		for (String folder : FOLDERS) {
			String url = GRAPH + folder + "/messages?" + DeliverabilityCheckMain.query(Map.of(
					"$select", SELECT,
					"$filter", "receivedDateTime ge " + since,
					"$top", String.valueOf(PAGE_SIZE)));
			HttpRequest request = HttpRequest.newBuilder(URI.create(url))
					.timeout(DeliverabilityCheckMain.HTTP_TIMEOUT)
					.header("Authorization", "Bearer " + accessToken)
					.GET()
					.build();
			HttpResponse<String> response = DeliverabilityCheckMain.HTTP.send(request, HttpResponse.BodyHandlers.ofString());
			if (response.statusCode() != 200) {
				throw new IOException("Graph " + folder + " of " + address + " returned " + response.statusCode()
						+ ": " + response.body());
			}
			JSONArray messages = new JSONObject(response.body()).optJSONArray("value");
			for (int i = 0; messages != null && i < messages.length(); i++) {
				JSONObject message = messages.getJSONObject(i);
				String fromAddress = Objects.toString(message.optQuery("/from/emailAddress/address"), null);
				if (!DeliverabilityHeaders.isOurDomain(fromAddress)) {
					continue;
				}
				result.add(new SeedMessage(folder,
						Instant.parse(message.getString("receivedDateTime")).toEpochMilli(),
						message.optString("subject"),
						headers(message.optJSONArray("internetMessageHeaders"))));
			}
		}
		return result;
	}

	private static Map<String, String> headers(JSONArray array) {
		Map<String, String> headers = new LinkedHashMap<>();
		for (int i = 0; array != null && i < array.length(); i++) {
			JSONObject header = array.getJSONObject(i);
			SeedMailbox.addHeader(headers, header.getString("name"), header.optString("value"));
		}
		return headers;
	}

	private static void saveToken(Path tokenFile, String address, JSONObject token) throws IOException {
		String signedIn = signedInAs(token.optString("id_token", null));
		if (signedIn != null && !address.equalsIgnoreCase(signedIn)) {
			throw new IllegalStateException("Outlook token of " + address + " belongs to " + signedIn);
		}
		String refreshToken = token.optString("refresh_token", null);
		if (refreshToken == null) {
			throw new IllegalStateException("No refresh token for " + address + ": the app needs offline_access");
		}
		Files.createDirectories(tokenFile.getParent());
		Path tmp = Files.createTempFile(tokenFile.getParent(), "token", ".tmp");
		Files.writeString(tmp, refreshToken);
		Files.move(tmp, tokenFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
	}

	private static String signedInAs(String idToken) {
		String[] parts = idToken == null ? new String[0] : idToken.split("\\.");
		if (parts.length != 3) {
			return null;
		}
		JSONObject claims = new JSONObject(new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8));
		return claims.optString("preferred_username", claims.optString("email", null));
	}

	private static String clientId() throws IOException {
		if (!CLIENT_ID.exists()) {
			throw new IllegalStateException("Put the client id of the Microsoft app into " + CLIENT_ID);
		}
		return Files.readString(CLIENT_ID.toPath()).trim();
	}

	private static Path tokenFile(String address) {
		return new File(HOME, PROVIDER + File.separator + address + ".refresh").toPath();
	}

}
