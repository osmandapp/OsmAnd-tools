package net.osmand.server.api.services;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.AlgorithmParameters;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;

import net.osmand.server.api.repo.CloudRestoreKeysRepository;
import net.osmand.server.api.repo.CloudRestoreKeysRepository.CloudRestoreKey;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.utils.exception.OsmAndPublicApiException;
import net.osmand.util.Algorithms;

/**
 * Zero-tap sign-in on a new Android phone (Android Restore Credentials, a WebAuthn ES256 key kept by Google Play
 * services). A signed-in device registers the public key of its restore key; after the user moves to a new phone,
 * the app signs a challenge with the restored key and gets a new device row with its own access token.
 * The old phone keeps its device and token.
 */
@Service
public class RestoreKeyService {

	protected static final Log LOG = LogFactory.getLog(RestoreKeyService.class);

	public static final String RP_ID = "osmand.net";
	private static final String RP_NAME = "OsmAnd";
	private static final String ANDROID_ORIGIN_PREFIX = "android:apk-key-hash:";
	private static final int COSE_ALG_ES256 = -7;
	private static final int FLAG_ATTESTED_CREDENTIAL_DATA = 0x40;
	private static final int CHALLENGE_BYTES = 32;
	private static final int LOGIN_CHALLENGE = -1;

	private static final Base64.Encoder B64URL = Base64.getUrlEncoder().withoutPadding();
	private static final Base64.Decoder B64URL_DECODER = Base64.getUrlDecoder();

	@Autowired
	CloudRestoreKeysRepository restoreKeysRepository;

	@Autowired
	CloudUserDevicesRepository devicesRepository;

	@Autowired
	CloudUsersRepository usersRepository;

	// comma separated android:apk-key-hash:<sha256 of signing certificate> origins; empty accepts any Android app origin
	@Value("${osmand.cloud.restore-key.origins:}")
	String allowedOrigins;

	private final ObjectMapper json = new ObjectMapper();
	private final ObjectMapper cbor = new ObjectMapper(new CBORFactory());
	private final SecureRandom random = new SecureRandom();

	// challenge -> device id that asked to create a key, or LOGIN_CHALLENGE; used once
	private final Cache<String, Integer> challenges = CacheBuilder.newBuilder()
			.expireAfterWrite(10, TimeUnit.MINUTES)
			.maximumSize(100_000)
			.build();

	public String createOptions(CloudUserDevice dev, CloudUser user) {
		ObjectNode options = json.createObjectNode();
		options.put("challenge", newChallenge(dev.id));
		options.putObject("rp").put("id", RP_ID).put("name", RP_NAME);
		options.putObject("user")
				.put("id", userHandle(user.id))
				.put("name", user.email)
				.put("displayName", user.email);
		options.putArray("pubKeyCredParams").addObject().put("type", "public-key").put("alg", COSE_ALG_ES256);
		options.put("attestation", "none");
		options.putObject("authenticatorSelection")
				.put("requireResidentKey", true)
				.put("residentKey", "required")
				.put("userVerification", "required");
		return options.toString();
	}

	public void register(CloudUserDevice dev, String responseJson) {
		RestoreKey key = verifyRegistration(dev.id, responseJson);
		restoreKeysRepository.deleteByDeviceid(dev.id);
		CloudRestoreKey row = new CloudRestoreKey();
		row.userid = dev.userid;
		row.deviceid = dev.id;
		row.credentialid = key.credentialId;
		row.publickey = Base64.getEncoder().encodeToString(key.publicKey.getEncoded());
		row.createtime = new Date();
		restoreKeysRepository.saveAndFlush(row);
		LOG.info(String.format("restore-key: registered for device %d", dev.id));
	}

	public String loginOptions() {
		ObjectNode options = json.createObjectNode();
		options.put("challenge", newChallenge(LOGIN_CHALLENGE));
		options.putArray("allowCredentials");
		options.put("rpId", RP_ID);
		options.put("userVerification", "discouraged");
		return options.toString();
	}

	// returns the user the key belongs to; the caller creates the new device
	public CloudUser login(String responseJson) {
		CloudRestoreKey key = verifyAssertion(responseJson);
		CloudUserDevice creator = devicesRepository.findById(key.deviceid);
		if (creator == null) {
			// the device that made the key logged in again or was removed: the key went with it
			restoreKeysRepository.delete(key);
			throw invalid("restore key is no longer valid");
		}
		CloudUser user = usersRepository.findById(key.userid);
		if (user == null) {
			throw invalid("restore key is no longer valid");
		}
		restoreKeysRepository.updateLastUseTime(key.id, new Date());
		return user;
	}

	RestoreKey verifyRegistration(int deviceId, String responseJson) {
		try {
			JsonNode response = json.readTree(responseJson);
			JsonNode body = response.path("response");
			checkClientData(b64(body.path("clientDataJSON").asText()), "webauthn.create", deviceId);

			JsonNode attestation = cbor.readTree(b64(body.path("attestationObject").asText()));
			byte[] authData = attestation.path("authData").binaryValue();
			checkRpIdHash(authData);
			if (authData == null || (authData[32] & FLAG_ATTESTED_CREDENTIAL_DATA) == 0) {
				throw invalid("no attested credential data");
			}
			// rpIdHash(32) flags(1) signCount(4) aaguid(16) credentialIdLength(2) credentialId publicKey(COSE)
			ByteBuffer buf = ByteBuffer.wrap(authData);
			buf.position(32 + 1 + 4 + 16);
			int idLength = buf.getShort() & 0xffff;
			byte[] credentialId = new byte[idLength];
			buf.get(credentialId);
			if (!Arrays.equals(credentialId, b64(response.path("id").asText()))) {
				throw invalid("credential id mismatch");
			}
			JsonNode coseKey;
			try (JsonParser parser = cbor.getFactory().createParser(authData, buf.position(), buf.remaining())) {
				coseKey = cbor.readTree(parser);
			}
			return new RestoreKey(B64URL.encodeToString(credentialId), es256PublicKey(coseKey));
		} catch (IOException | GeneralSecurityException | RuntimeException e) {
			if (e instanceof OsmAndPublicApiException pe) {
				throw pe;
			}
			LOG.warn("restore-key: registration rejected: " + e.getMessage());
			throw invalid("restore key registration is not valid");
		}
	}

	CloudRestoreKey verifyAssertion(String responseJson) {
		try {
			JsonNode response = json.readTree(responseJson);
			JsonNode body = response.path("response");
			byte[] clientData = b64(body.path("clientDataJSON").asText());
			checkClientData(clientData, "webauthn.get", LOGIN_CHALLENGE);
			byte[] authData = b64(body.path("authenticatorData").asText());
			checkRpIdHash(authData);

			CloudRestoreKey key = restoreKeysRepository.findByCredentialid(
					B64URL.encodeToString(b64(response.path("id").asText())));
			if (key == null) {
				throw invalid("restore key is not registered");
			}
			String userHandle = body.path("userHandle").asText("");
			if (!userHandle.isEmpty() && !Arrays.equals(b64(userHandle), b64(userHandle(key.userid)))) {
				throw invalid("restore key belongs to another user");
			}
			PublicKey publicKey = KeyFactory.getInstance("EC")
					.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(key.publickey)));
			Signature signature = Signature.getInstance("SHA256withECDSA");
			signature.initVerify(publicKey);
			signature.update(authData);
			signature.update(sha256(clientData));
			if (!signature.verify(b64(body.path("signature").asText()))) {
				throw invalid("restore key signature is not valid");
			}
			return key;
		} catch (IOException | GeneralSecurityException | RuntimeException e) {
			if (e instanceof OsmAndPublicApiException pe) {
				throw pe;
			}
			LOG.warn("restore-key: sign-in rejected: " + e.getMessage());
			throw invalid("restore key sign-in is not valid");
		}
	}

	private void checkClientData(byte[] clientDataJson, String type, int challengeOwner) throws IOException {
		JsonNode clientData = json.readTree(clientDataJson);
		if (!type.equals(clientData.path("type").asText())) {
			throw invalid("wrong client data type");
		}
		String challenge = clientData.path("challenge").asText();
		Integer owner = challenges.getIfPresent(challenge);
		if (owner == null || owner != challengeOwner) {
			throw invalid("challenge is unknown or expired");
		}
		challenges.invalidate(challenge);
		String origin = clientData.path("origin").asText();
		if (!isAllowedOrigin(origin)) {
			LOG.warn("restore-key: origin is not allowed: " + origin);
			throw invalid("origin is not allowed");
		}
	}

	private boolean isAllowedOrigin(String origin) {
		if (!origin.startsWith(ANDROID_ORIGIN_PREFIX)) {
			return false;
		}
		if (Algorithms.isEmpty(allowedOrigins)) {
			return true;
		}
		Set<String> allowed = new HashSet<>();
		for (String o : allowedOrigins.split(",")) {
			allowed.add(o.trim());
		}
		return allowed.contains(origin);
	}

	private void checkRpIdHash(byte[] authData) throws GeneralSecurityException {
		if (authData == null || authData.length < 37) {
			throw invalid("authenticator data is too short");
		}
		byte[] expected = sha256(RP_ID.getBytes(StandardCharsets.UTF_8));
		if (!MessageDigest.isEqual(expected, Arrays.copyOfRange(authData, 0, 32))) {
			throw invalid("wrong relying party");
		}
	}

	private static PublicKey es256PublicKey(JsonNode coseKey) throws IOException, GeneralSecurityException {
		// COSE_Key: 1 kty = 2 (EC2), 3 alg = -7 (ES256), -1 crv = 1 (P-256), -2 x, -3 y
		if (coseKey.path("1").asInt() != 2 || coseKey.path("3").asInt() != COSE_ALG_ES256
				|| coseKey.path("-1").asInt() != 1) {
			throw new GeneralSecurityException("only ES256 P-256 keys are supported");
		}
		BigInteger x = new BigInteger(1, coseKey.path("-2").binaryValue());
		BigInteger y = new BigInteger(1, coseKey.path("-3").binaryValue());
		AlgorithmParameters parameters = AlgorithmParameters.getInstance("EC");
		parameters.init(new ECGenParameterSpec("secp256r1"));
		ECParameterSpec spec = parameters.getParameterSpec(ECParameterSpec.class);
		return KeyFactory.getInstance("EC").generatePublic(new ECPublicKeySpec(new ECPoint(x, y), spec));
	}

	private String newChallenge(int owner) {
		byte[] bytes = new byte[CHALLENGE_BYTES];
		random.nextBytes(bytes);
		String challenge = B64URL.encodeToString(bytes);
		challenges.put(challenge, owner);
		return challenge;
	}

	static String userHandle(int userId) {
		return B64URL.encodeToString(String.valueOf(userId).getBytes(StandardCharsets.UTF_8));
	}

	private static byte[] b64(String value) {
		return B64URL_DECODER.decode(value);
	}

	private static byte[] sha256(byte[] data) throws GeneralSecurityException {
		return MessageDigest.getInstance("SHA-256").digest(data);
	}

	private static OsmAndPublicApiException invalid(String message) {
		return new OsmAndPublicApiException(UserdataService.ERROR_CODE_PROVIDED_TOKEN_IS_NOT_VALID, message);
	}

	record RestoreKey(String credentialId, PublicKey publicKey) {
	}
}
