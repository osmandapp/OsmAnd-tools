package net.osmand.server.api.services;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Before;
import org.junit.Test;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;
import com.fasterxml.jackson.dataformat.cbor.CBORGenerator;

import net.osmand.server.api.repo.CloudRestoreKeysRepository;
import net.osmand.server.api.repo.CloudRestoreKeysRepository.CloudRestoreKey;
import net.osmand.server.api.repo.CloudUserDevicesRepository;
import net.osmand.server.api.repo.CloudUserDevicesRepository.CloudUserDevice;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.CloudUsersRepository.CloudUser;
import net.osmand.server.utils.exception.OsmAndPublicApiException;

// Plays the part of Google Play services: creates an ES256 restore key and signs WebAuthn data with it
public class RestoreKeyServiceTest {

	private static final String ORIGIN = "android:apk-key-hash:test-hash";
	private static final Base64.Encoder B64URL = Base64.getUrlEncoder().withoutPadding();

	private final ObjectMapper json = new ObjectMapper();
	private final CBORFactory cborFactory = new CBORFactory();

	private RestoreKeyService service;
	private KeyPair keyPair;
	private final byte[] credentialId = "credential-1".getBytes(StandardCharsets.UTF_8);
	private final AtomicReference<CloudRestoreKey> stored = new AtomicReference<>();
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
		service.allowedOrigins = "";
		service.restoreKeysRepository = mock(CloudRestoreKeysRepository.class);
		service.devicesRepository = mock(CloudUserDevicesRepository.class);
		service.usersRepository = mock(CloudUsersRepository.class);
		when(service.restoreKeysRepository.saveAndFlush(any())).thenAnswer(inv -> {
			stored.set(inv.getArgument(0));
			return inv.getArgument(0);
		});
		when(service.restoreKeysRepository.findByCredentialid(any()))
				.thenAnswer(inv -> stored.get() != null && stored.get().credentialid.equals(inv.getArgument(0))
						? stored.get() : null);
		when(service.devicesRepository.findById(oldPhone.id)).thenReturn(oldPhone);
		when(service.usersRepository.findById(user.id)).thenReturn(user);
	}

	@Test
	public void newPhoneSignsInWithRestoredKey() throws Exception {
		register();
		assertNotNull(stored.get());
		assertEquals(user.id, stored.get().userid);
		assertEquals(oldPhone.id, stored.get().deviceid);

		CloudUser signedIn = service.login(assertion(challenge(service.loginOptions()), ORIGIN, false));
		assertSame(user, signedIn);
	}

	@Test
	public void challengeWorksOnce() throws Exception {
		register();
		String response = assertion(challenge(service.loginOptions()), ORIGIN, false);
		service.login(response);
		expectRejected(response);
	}

	@Test
	public void wrongSignatureIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(service.loginOptions()), ORIGIN, true));
	}

	@Test
	public void webOriginIsRejected() throws Exception {
		register();
		expectRejected(assertion(challenge(service.loginOptions()), "https://osmand.net", false));
	}

	@Test
	public void unknownChallengeIsRejected() throws Exception {
		register();
		String foreign = B64URL.encodeToString(new byte[32]);
		expectRejected(assertion(foreign, ORIGIN, false));
	}

	@Test
	public void createChallengeCannotSignIn() throws Exception {
		register();
		String createChallenge = challenge(service.createOptions(oldPhone, user));
		expectRejected(assertion(createChallenge, ORIGIN, false));
	}

	@Test
	public void keyOfLoggedOutDeviceIsRejected() throws Exception {
		register();
		when(service.devicesRepository.findById(oldPhone.id)).thenReturn(null);
		expectRejected(assertion(challenge(service.loginOptions()), ORIGIN, false));
	}

	private void register() throws Exception {
		JsonNode options = json.readTree(service.createOptions(oldPhone, user));
		assertEquals(RestoreKeyService.RP_ID, options.path("rp").path("id").asText());
		assertEquals(RestoreKeyService.userHandle(user.id), options.path("user").path("id").asText());

		byte[] clientData = clientData("webauthn.create", options.path("challenge").asText(), ORIGIN);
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
		byte[] clientData = clientData("webauthn.get", challenge, origin);
		ByteArrayOutputStream authData = new ByteArrayOutputStream();
		authData.write(sha256(RestoreKeyService.RP_ID.getBytes(StandardCharsets.UTF_8)));
		authData.write(0x00); // restore keys come back without UP and UV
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

	private String challenge(String optionsJson) throws Exception {
		return json.readTree(optionsJson).path("challenge").asText();
	}

	private static byte[] sha256(byte[] data) throws Exception {
		return MessageDigest.getInstance("SHA-256").digest(data);
	}

	private void expectRejected(String response) {
		try {
			service.login(response);
			fail("expected the restore key sign-in to be rejected");
		} catch (OsmAndPublicApiException expected) {
			// rejected
		}
	}
}
