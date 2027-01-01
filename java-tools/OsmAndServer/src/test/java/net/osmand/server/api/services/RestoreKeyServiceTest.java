package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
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
		tablet.restorekey = Base64.getEncoder().encodeToString(generator.generateKeyPair().getPublic().getEncoded());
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
		when(service.devicesRepository.findByUserid(user.id)).thenAnswer(inv -> new ArrayList<>(devices));
		when(service.usersRepository.findById(user.id)).thenReturn(user);
	}

	@Test
	public void newPhoneSignsInWithRestoredKey() throws Exception {
		register();
		assertNotNull(oldPhone.restorekey);
		assertEquals(oldPhone.id, service.findSigningDevice(assertion(challenge(0), false)).id);

		CloudUser signedIn = service.login(assertion(challenge(0), false));
		assertSame(user, signedIn);
	}

	@Test
	public void invalidSignInIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(0), true), NOT_REGISTERED);
		expectRejected(assertion("webauthn.create", challenge(0), false), "wrong client data type");
		expectRejected(assertion(challenge(-RestoreKeyService.CHALLENGE_MAX_AGE_MS - 60_000), false), EXPIRED);
		devices.remove(oldPhone);
		expectRejected(assertion(challenge(0), false), NOT_REGISTERED);
	}

	@Test
	public void keyWorksAfterLogoutUntilTtl() throws Exception {
		register();
		service.logout(oldPhone);
		assertNotNull(oldPhone.restorekeyexpire);
		assertSame(user, service.login(assertion(challenge(0), false)));

		oldPhone.restorekeyexpire = new Date(System.currentTimeMillis() - 1);
		expectRejected(assertion(challenge(0), false), NOT_REGISTERED);
	}

	@Test
	public void dbErrorIsNotRejection() throws Exception {
		register();
		String response = assertion(challenge(0), false);
		when(service.devicesRepository.findByUserid(user.id)).thenThrow(new DataAccessResourceFailureException("db"));
		assertThrows(DataAccessResourceFailureException.class, () -> service.login(response));
	}

	private CloudUserDevice device(int id) {
		return devices.stream().filter(d -> d.id == id).findFirst().orElseThrow();
	}

	private void register() throws Exception {
		byte[] clientData = clientData("webauthn.create", challenge(0));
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

	private String assertion(String challenge, boolean tamper) throws Exception {
		return assertion("webauthn.get", challenge, tamper);
	}

	private String assertion(String type, String challenge, boolean tamper) throws Exception {
		byte[] clientData = clientData(type, challenge);
		ByteArrayOutputStream authData = new ByteArrayOutputStream();
		authData.write(sha256(RestoreKeyService.RP_ID.getBytes(StandardCharsets.UTF_8)));
		authData.write(SIGN_IN_FLAGS);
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

	private byte[] clientData(String type, String challenge) throws Exception {
		ObjectNode clientData = json.createObjectNode();
		clientData.put("type", type);
		clientData.put("challenge", challenge);
		clientData.put("origin", ORIGIN);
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
		int code = EXPIRED.equals(message) ? UserdataService.ERROR_CODE_DEVICE_TIME_IS_NOT_VALID
				: UserdataService.ERROR_CODE_PROVIDED_TOKEN_IS_NOT_VALID;
		OsmAndPublicApiException e = assertThrows(OsmAndPublicApiException.class, () -> service.login(response));
		assertEquals(message, e.getMessage());
		assertEquals(code, e.getErrorCode());
	}
}
