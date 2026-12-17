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
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.ECParameterSpec;
import java.security.spec.ECPoint;
import java.security.spec.ECPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;

import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.utils.exception.OsmAndPublicApiException;
import net.osmand.util.Algorithms;

/** Restore keys, https://developer.android.com/identity/sign-in/restore-credentials-implementation */
@Service
public class RestoreKeyService {

	protected static final Log LOG = LogFactory.getLog(RestoreKeyService.class);

	public static final String RP_ID = "osmand.net";
	private static final byte[] RP_ID_HASH = DigestUtils.sha256(RP_ID.getBytes(StandardCharsets.UTF_8));
	private static final String ANDROID_ORIGIN_PREFIX = "android:apk-key-hash:";
	private static final int COSE_ALG_ES256 = -7;
	private static final int FLAG_ATTESTED_CREDENTIAL_DATA = 0x40;
	private static final int CHALLENGE_TIME_BYTES = 8;
	private static final int CHALLENGE_RANDOM_BYTES = 16;
	private static final int CHALLENGE_MIN_BYTES = CHALLENGE_TIME_BYTES + CHALLENGE_RANDOM_BYTES;
	static final long CHALLENGE_MAX_AGE_MS = TimeUnit.MINUTES.toMillis(5);
	static final long LOGOUT_KEY_TTL_MS = TimeUnit.DAYS.toMillis(7);
	static final int MAX_RESTORE_KEYS = 10;

	// authenticator data: rpIdHash(32) flags(1) signCount(4), for a new key then aaguid(16) credentialIdLength(2) ...
	private static final int RP_ID_HASH_LENGTH = 32;
	private static final int FLAGS_OFFSET = RP_ID_HASH_LENGTH;
	private static final int AUTH_DATA_MIN_LENGTH = FLAGS_OFFSET + 1 + 4;
	private static final int CREDENTIAL_ID_LENGTH_OFFSET = AUTH_DATA_MIN_LENGTH + 16;

	private static final Base64.Encoder B64URL_ENCODER = Base64.getUrlEncoder().withoutPadding();
	private static final Base64.Decoder B64URL_DECODER = Base64.getUrlDecoder();

	@Autowired
	CloudUserDevicesRepository devicesRepository;

	@Autowired
	CloudUsersRepository usersRepository;

	private Set<String> allowedOrigins = Set.of();

	private final ObjectMapper jsonMapper = new ObjectMapper();
	private final ObjectMapper cborMapper = new ObjectMapper(new CBORFactory());

	// comma separated android:apk-key-hash:<sha256 of signing certificate> origins; empty accepts any Android app origin
	@Value("${osmand.cloud.restore-key.origins:}")
	void setAllowedOrigins(String origins) {
		Set<String> allowed = new HashSet<>();
		for (String origin : origins.split(",")) {
			if (!origin.isBlank()) {
				allowed.add(origin.trim());
			}
		}
		allowedOrigins = allowed;
	}

	// one restore key per app on a device: a new key replaces the old one
	public void register(CloudUserDevice dev, String responseJson) {
		PublicKey key = verifyRegistration(responseJson);
		devicesRepository.updateRestoreKey(dev.id, Base64.getEncoder().encodeToString(key.getEncoded()));
		LOG.info(String.format("restore-key: registered for device %d", dev.id));
		dropOldestKeys(dev);
	}

	// key-limit rotation for keys of removed apps: https://developer.android.com/identity/sign-in/restore-credentials-implementation#server-side-guidelines
	private void dropOldestKeys(CloudUserDevice dev) {
		List<CloudUserDevice> others = devicesRepository.findByUserid(dev.userid).stream()
				.filter(d -> d.id != dev.id && !Algorithms.isEmpty(d.restorekey))
				.sorted(Comparator.comparing((CloudUserDevice d) -> d.udpatetime,
						Comparator.nullsLast(Comparator.<Date>reverseOrder())))
				.toList();
		for (CloudUserDevice d : others.subList(Math.min(others.size(), MAX_RESTORE_KEYS - 1), others.size())) {
			devicesRepository.clearRestoreKey(d.id);
			LOG.info(String.format("restore-key: dropped the oldest key of device %d", d.id));
		}
	}

	// on logout, after a transition TTL for a phone moved just before: https://developer.android.com/identity/sign-in/restore-credentials-implementation#server-side-guidelines
	public void logout(CloudUserDevice dev) {
		devicesRepository.expireRestoreKey(dev.id, new Date(System.currentTimeMillis() + LOGOUT_KEY_TTL_MS));
		LOG.info(String.format("restore-key: expires for device %d", dev.id));
	}

	// returns the user the key belongs to; the caller creates the new device
	public CloudUser login(String responseJson) {
		CloudUserDevice creator = findSigningDevice(responseJson);
		CloudUser user = usersRepository.findById(creator.userid);
		if (user == null) {
			throw invalid("restore key is no longer valid");
		}
		LOG.info(String.format("restore-key: key of device %d used", creator.id));
		return user;
	}

	PublicKey verifyRegistration(String responseJson) {
		try {
			JsonNode response = jsonMapper.readTree(responseJson);
			JsonNode body = response.path("response");
			checkClientData(decodeBase64Url(body.path("clientDataJSON").asText()), "webauthn.create");

			JsonNode attestation = cborMapper.readTree(decodeBase64Url(body.path("attestationObject").asText()));
			byte[] authData = attestation.path("authData").binaryValue();
			checkRpIdHash(authData);
			if ((authData[FLAGS_OFFSET] & FLAG_ATTESTED_CREDENTIAL_DATA) == 0) {
				throw invalid("no attested credential data");
			}
			ByteBuffer buf = ByteBuffer.wrap(authData);
			buf.position(CREDENTIAL_ID_LENGTH_OFFSET);
			int idLength = buf.getShort() & 0xffff;
			byte[] credentialId = new byte[idLength];
			buf.get(credentialId);
			if (!Arrays.equals(credentialId, decodeBase64Url(response.path("id").asText()))) {
				throw invalid("credential id mismatch");
			}
			JsonNode coseKey;
			try (JsonParser parser = cborMapper.getFactory().createParser(authData, buf.position(), buf.remaining())) {
				coseKey = cborMapper.readTree(parser);
			}
			return es256PublicKey(coseKey);
		} catch (IOException | GeneralSecurityException | RuntimeException e) {
			if (e instanceof OsmAndPublicApiException pe) {
				throw pe;
			}
			LOG.warn("restore-key: registration rejected: " + e.getMessage());
			throw invalid("restore key registration is not valid");
		}
	}

	CloudUserDevice findSigningDevice(String responseJson) {
		Assertion assertion = parseAssertion(responseJson);
		for (CloudUserDevice device : devicesRepository.findByUserid(assertion.userId())) {
			if (!Algorithms.isEmpty(device.restorekey) && !isExpired(device) && isSignedBy(device.restorekey, assertion)) {
				return device;
			}
		}
		throw invalid("restore key is not registered or no longer valid");
	}

	private Assertion parseAssertion(String responseJson) {
		try {
			JsonNode response = jsonMapper.readTree(responseJson);
			JsonNode body = response.path("response");
			byte[] clientData = decodeBase64Url(body.path("clientDataJSON").asText());
			checkChallengeTime(checkClientData(clientData, "webauthn.get"));
			byte[] authData = decodeBase64Url(body.path("authenticatorData").asText());
			checkRpIdHash(authData);

			int userId = parseUserHandle(body.path("userHandle").asText(""));
			byte[] signatureBytes = decodeBase64Url(body.path("signature").asText());
			return new Assertion(userId, authData, DigestUtils.sha256(clientData), signatureBytes);
		} catch (IOException | RuntimeException e) {
			if (e instanceof OsmAndPublicApiException pe) {
				throw pe;
			}
			LOG.warn("restore-key: sign-in rejected: " + e.getMessage());
			throw invalid("restore key sign-in is not valid");
		}
	}

	private static boolean isExpired(CloudUserDevice device) {
		return device.restorekeyexpire != null && device.restorekeyexpire.before(new Date());
	}

	private static boolean isSignedBy(String restoreKey, Assertion assertion) {
		try {
			PublicKey publicKey = KeyFactory.getInstance("EC")
					.generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(restoreKey)));
			Signature verifier = Signature.getInstance("SHA256withECDSA");
			verifier.initVerify(publicKey);
			verifier.update(assertion.authData());
			verifier.update(assertion.clientDataHash());
			return verifier.verify(assertion.signatureBytes());
		} catch (GeneralSecurityException | IllegalArgumentException e) {
			LOG.warn("restore-key: signature check failed: " + e.getMessage());
			return false;
		}
	}

	private JsonNode checkClientData(byte[] clientDataJson, String type) throws IOException {
		JsonNode clientData = jsonMapper.readTree(clientDataJson);
		if (!type.equals(clientData.path("type").asText())) {
			throw invalid("wrong client data type");
		}
		String origin = clientData.path("origin").asText();
		if (!isAllowedOrigin(origin)) {
			LOG.warn("restore-key: origin is not allowed: " + origin);
			throw invalid("origin is not allowed");
		}
		return clientData;
	}

	// sign-in only: register data is not signed (attestation none), the device token protects it
	private void checkChallengeTime(JsonNode clientData) {
		byte[] challenge = decodeBase64Url(clientData.path("challenge").asText());
		if (challenge.length < CHALLENGE_MIN_BYTES) {
			throw invalid("challenge is too short");
		}
		long time = ByteBuffer.wrap(challenge, 0, CHALLENGE_TIME_BYTES).getLong();
		if (Math.abs(System.currentTimeMillis() - time) > CHALLENGE_MAX_AGE_MS) {
			LOG.warn("restore-key: challenge time is off by " + (System.currentTimeMillis() - time) + " ms");
			throw invalid("challenge is expired, check the device time");
		}
	}

	private boolean isAllowedOrigin(String origin) {
		return origin.startsWith(ANDROID_ORIGIN_PREFIX) && (allowedOrigins.isEmpty() || allowedOrigins.contains(origin));
	}

	private void checkRpIdHash(byte[] authData) {
		if (authData == null || authData.length < AUTH_DATA_MIN_LENGTH) {
			throw invalid("authenticator data is too short");
		}
		if (!MessageDigest.isEqual(RP_ID_HASH, Arrays.copyOfRange(authData, 0, RP_ID_HASH_LENGTH))) {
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

	// user.id the app puts into the creation options: base64url of the decimal Cloud user id (BACKUP_USER_ID)
	static String userHandle(int userId) {
		return B64URL_ENCODER.encodeToString(String.valueOf(userId).getBytes(StandardCharsets.UTF_8));
	}

	private static int parseUserHandle(String userHandle) {
		if (Algorithms.isEmpty(userHandle)) {
			throw invalid("no user handle");
		}
		try {
			return Integer.parseInt(new String(decodeBase64Url(userHandle), StandardCharsets.UTF_8));
		} catch (NumberFormatException e) {
			throw invalid("wrong user handle");
		}
	}

	private static byte[] decodeBase64Url(String value) {
		return B64URL_DECODER.decode(value);
	}

	private static OsmAndPublicApiException invalid(String message) {
		return new OsmAndPublicApiException(UserdataService.ERROR_CODE_PROVIDED_TOKEN_IS_NOT_VALID, message);
	}

	private record Assertion(int userId, byte[] authData, byte[] clientDataHash, byte[] signatureBytes) {
	}
}
