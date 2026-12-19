package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Before;
import org.junit.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;
import com.fasterxml.jackson.dataformat.cbor.CBORGenerator;

import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.utils.exception.OsmAndPublicApiException;

// Plays the part of Google Play services: creates an ES256 restore key and signs WebAuthn data with it
public class RestoreKeyServiceTest {

	private static final String ORIGIN = "android:apk-key-hash:test-hash";
	private static final Base64.Encoder B64URL = Base64.getUrlEncoder().withoutPadding();
	private static final SecureRandom RANDOM = new SecureRandom();
	private static final String EXPIRED = "challenge is expired, check the device time";
	private static final String NOT_REGISTERED = "restore key is not registered or no longer valid";
	// as Play services sends them on sign-in: user present and backup eligible, not user verified
	private static final int SIGN_IN_FLAGS = 0x09;
	private static final int USER_PRESENT = 0x01;

	private final ObjectMapper json = new ObjectMapper();
	private final CBORFactory cborFactory = new CBORFactory();

	private RestoreKeyService service;
	private KeyPair keyPair;
	private final byte[] credentialId = "credential-1".getBytes(StandardCharsets.UTF_8);
	private final List<CloudUserDevice> devices = new ArrayList<>();
	private CloudUserDevice oldPhone;
	private CloudUser user;

	@Before
	public void setUp() throws Exception {
		KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
		generator.initialize(new ECGenParameterSpec("secp256r1"));
		keyPair = generator.generateKeyPair();

		user = new CloudUser();
		user.id = 42;
		user.email = "user@example.com";
		oldPhone = new CloudUserDevice();
		oldPhone.id = 7;
		oldPhone.userid = user.id;

		service = new RestoreKeyService();
		service.devicesRepository = mock(CloudUserDevicesRepository.class);
		service.usersRepository = mock(CloudUsersRepository.class);
		// another device of the user with a key of its own, and one without a key
		CloudUserDevice tablet = new CloudUserDevice();
		tablet.id = 8;
		tablet.userid = user.id;
		KeyPairGenerator generator2 = KeyPairGenerator.getInstance("EC");
		generator2.initialize(new ECGenParameterSpec("secp256r1"));
		tablet.restorekey = Base64.getEncoder().encodeToString(generator2.generateKeyPair().getPublic().getEncoded());
		CloudUserDevice web = new CloudUserDevice();
		web.id = 9;
		web.userid = user.id;
		devices.add(tablet);
		devices.add(web);
		devices.add(oldPhone);
		doAnswer(inv -> {
			CloudUserDevice d = device(inv.getArgument(0));
			d.restorekey = inv.getArgument(1);
			d.restorekeyexpire = null;
			return null;
		}).when(service.devicesRepository).updateRestoreKey(anyInt(), anyString());
		doAnswer(inv -> {
			CloudUserDevice d = device(inv.getArgument(0));
			if (d.restorekey != null) {
				d.restorekeyexpire = inv.getArgument(1);
			}
			return null;
		}).when(service.devicesRepository).expireRestoreKey(anyInt(), any(Date.class));
		doAnswer(inv -> {
			CloudUserDevice d = device(inv.getArgument(0));
			d.restorekey = null;
			d.restorekeyexpire = null;
			return null;
		}).when(service.devicesRepository).clearRestoreKey(anyInt());
		when(service.devicesRepository.findByUserid(user.id)).thenAnswer(inv -> new ArrayList<>(devices));
		when(service.usersRepository.findById(user.id)).thenReturn(user);
	}

	@Test
	public void newPhoneSignsInWithRestoredKey() throws Exception {
		register();
		assertNotNull(oldPhone.restorekey);
		assertEquals(oldPhone.id, service.findSigningDevice(assertion(challenge(0), ORIGIN, false)).id);

		CloudUser signedIn = service.login(assertion(challenge(0), ORIGIN, false));
		assertSame(user, signedIn);
	}

	@Test
	public void deviceClockWithinWindowIsAccepted() throws Exception {
		register();
		long skew = RestoreKeyService.CHALLENGE_MAX_AGE_MS - 60_000;
		assertSame(user, service.login(assertion(challenge(-skew), ORIGIN, false)));
		assertSame(user, service.login(assertion(challenge(skew), ORIGIN, false)));
	}

	@Test
	public void oldChallengeIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(-RestoreKeyService.CHALLENGE_MAX_AGE_MS - 60_000), ORIGIN, false), EXPIRED);
	}

	@Test
	public void futureChallengeIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(RestoreKeyService.CHALLENGE_MAX_AGE_MS + 60_000), ORIGIN, false), EXPIRED);
	}

	@Test
	public void shortChallengeIsRejected() throws Exception {
		register();
		expectRejected(assertion(B64URL.encodeToString(ByteBuffer.allocate(8)
				.putLong(System.currentTimeMillis()).array()), ORIGIN, false), "challenge is too short");
	}

	@Test
	public void wrongSignatureIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(0), ORIGIN, true), NOT_REGISTERED);
	}

	@Test
	public void signInWithoutUserPresenceIsRejected() throws Exception {
		register();
		expectRejected(assertion("webauthn.get", challenge(0), ORIGIN, false, SIGN_IN_FLAGS & ~USER_PRESENT),
				"user is not present");
	}

	@Test
	public void webOriginIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(0), "https://osmand.net", false), "origin is not allowed");
	}

	@Test
	public void registrationDataCannotSignIn() throws Exception {
		register();
		expectRejected(assertion("webauthn.create", challenge(0), ORIGIN, false), "wrong client data type");
	}

	@Test
	public void keyOfDeletedDeviceIsRejected() throws Exception {
		register();
		devices.remove(oldPhone);
		expectRejected(assertion(challenge(0), ORIGIN, false), NOT_REGISTERED);
	}

	@Test
	public void keyWorksForTransitionAfterLogout() throws Exception {
		register();
		service.logout(oldPhone);
		assertNotNull(oldPhone.restorekeyexpire);
		assertSame(user, service.login(assertion(challenge(0), ORIGIN, false)));
	}

	@Test
	public void keyExpiresAfterLogoutTtl() throws Exception {
		register();
		service.logout(oldPhone);
		oldPhone.restorekeyexpire = new Date(System.currentTimeMillis() - 1);
		expectRejected(assertion(challenge(0), ORIGIN, false), NOT_REGISTERED);
	}

	@Test
	public void oldestKeysAreDroppedOverLimit() throws Exception {
		long now = System.currentTimeMillis();
		for (int i = 0; i < RestoreKeyService.MAX_RESTORE_KEYS; i++) {
			CloudUserDevice d = new CloudUserDevice();
			d.id = 100 + i;
			d.userid = user.id;
			d.restorekey = "key" + i;
			d.udpatetime = new Date(now - i * 1000L);
			devices.add(d);
		}
		register();
		assertEquals(RestoreKeyService.MAX_RESTORE_KEYS, devices.stream().filter(d -> d.restorekey != null).count());
		assertNotNull(oldPhone.restorekey);
		assertNotNull(device(100).restorekey);
		assertNull(device(100 + RestoreKeyService.MAX_RESTORE_KEYS - 1).restorekey);
	}

	@Test
	public void registrationIgnoresDeviceClock() throws Exception {
		register(challenge(-TimeUnit.HOURS.toMillis(1)));
		assertSame(user, service.login(assertion(challenge(0), ORIGIN, false)));
	}

	@Test
	public void dbErrorIsNotRejection() throws Exception {
		register();
		String response = assertion(challenge(0), ORIGIN, false);
		when(service.devicesRepository.findByUserid(user.id)).thenThrow(new DataAccessResourceFailureException("db"));
		assertThrows(DataAccessResourceFailureException.class, () -> service.login(response));
	}

	private void register() throws Exception {
		register(challenge(0));
	}

	private CloudUserDevice device(int id) {
		return devices.stream().filter(d -> d.id == id).findFirst().orElseThrow();
	}

	private void register(String challenge) throws Exception {
		byte[] clientData = clientData("webauthn.create", challenge, ORIGIN);
		ByteArrayOutputStream authData = new ByteArrayOutputStream();
		authData.write(sha256(RestoreKeyService.RP_ID.getBytes(StandardCharsets.UTF_8)));
		authData.write(0x45); // UP, UV, AT
		authData.write(new byte[4]); // sign count
		authData.write(new byte[16]); // aaguid
		authData.write(ByteBuffer.allocate(2).putShort((short) credentialId.length).array());
		authData.write(credentialId);
		authData.write(coseKey((ECPublicKey) keyPair.getPublic()));

		ByteArrayOutputStream attestation = new ByteArrayOutputStream();
		try (CBORGenerator gen = cborFactory.createGenerator(attestation)) {
			gen.writeStartObject();
			gen.writeStringField("fmt", "none");
			gen.writeFieldName("attStmt");
			gen.writeStartObject();
			gen.writeEndObject();
			gen.writeBinaryField("authData", authData.toByteArray());
			gen.writeEndObject();
		}
		ObjectNode response = json.createObjectNode();
		response.put("id", B64URL.encodeToString(credentialId));
		response.put("type", "public-key");
		response.putObject("response")
				.put("clientDataJSON", B64URL.encodeToString(clientData))
				.put("attestationObject", B64URL.encodeToString(attestation.toByteArray()));
		service.register(oldPhone, response.toString());
	}

	private String assertion(String challenge, String origin, boolean tamper) throws Exception {
		return assertion("webauthn.get", challenge, origin, tamper);
	}

	private String assertion(String type, String challenge, String origin, boolean tamper) throws Exception {
		return assertion(type, challenge, origin, tamper, SIGN_IN_FLAGS);
	}

	private String assertion(String type, String challenge, String origin, boolean tamper, int flags) throws Exception {
		byte[] clientData = clientData(type, challenge, origin);
		ByteArrayOutputStream authData = new ByteArrayOutputStream();
		authData.write(sha256(RestoreKeyService.RP_ID.getBytes(StandardCharsets.UTF_8)));
		authData.write(flags);
		authData.write(new byte[4]);
		byte[] auth = authData.toByteArray();

		Signature signer = Signature.getInstance("SHA256withECDSA");
		signer.initSign(keyPair.getPrivate());
		signer.update(auth);
		signer.update(sha256(clientData));
		byte[] signature = signer.sign();
		if (tamper) {
			auth = Arrays.copyOf(auth, auth.length);
			auth[auth.length - 1] = 1;
		}
		ObjectNode response = json.createObjectNode();
		response.put("id", B64URL.encodeToString(credentialId));
		response.put("type", "public-key");
		response.putObject("response")
				.put("clientDataJSON", B64URL.encodeToString(clientData))
				.put("authenticatorData", B64URL.encodeToString(auth))
				.put("signature", B64URL.encodeToString(signature))
				.put("userHandle", RestoreKeyService.userHandle(user.id));
		return response.toString();
	}

	private byte[] clientData(String type, String challenge, String origin) throws Exception {
		ObjectNode clientData = json.createObjectNode();
		clientData.put("type", type);
		clientData.put("challenge", challenge);
		clientData.put("origin", origin);
		return json.writeValueAsBytes(clientData);
	}

	private byte[] coseKey(ECPublicKey key) throws Exception {
		ByteArrayOutputStream out = new ByteArrayOutputStream();
		try (CBORGenerator gen = cborFactory.createGenerator(out)) {
			gen.writeStartObject();
			gen.writeFieldId(1);
			gen.writeNumber(2);
			gen.writeFieldId(3);
			gen.writeNumber(-7);
			gen.writeFieldId(-1);
			gen.writeNumber(1);
			gen.writeFieldId(-2);
			gen.writeBinary(unsigned32(key.getW().getAffineX()));
			gen.writeFieldId(-3);
			gen.writeBinary(unsigned32(key.getW().getAffineY()));
			gen.writeEndObject();
		}
		return out.toByteArray();
	}

	private static byte[] unsigned32(BigInteger value) {
		byte[] bytes = value.toByteArray();
		byte[] result = new byte[32];
		int copy = Math.min(bytes.length, 32);
		System.arraycopy(bytes, bytes.length - copy, result, 32 - copy, copy);
		return result;
	}

	// what the app sends: its current time (shifted by skewMs) and 16 random bytes
	private static String challenge(long skewMs) {
		byte[] random = new byte[16];
		RANDOM.nextBytes(random);
		return B64URL.encodeToString(ByteBuffer.allocate(24)
				.putLong(System.currentTimeMillis() + skewMs).put(random).array());
	}

	private static byte[] sha256(byte[] data) throws Exception {
		return MessageDigest.getInstance("SHA-256").digest(data);
	}

	private void expectRejected(String response, String message) {
		OsmAndPublicApiException e = assertThrows(OsmAndPublicApiException.class, () -> service.login(response));
		assertEquals(message, e.getMessage());
	}
}
