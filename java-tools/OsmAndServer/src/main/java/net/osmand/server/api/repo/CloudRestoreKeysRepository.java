package net.osmand.server.api.repo;

import java.io.Serial;
import java.io.Serializable;
import java.util.Date;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Temporal;
import jakarta.persistence.TemporalType;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import net.osmand.server.api.repo.CloudRestoreKeysRepository.CloudRestoreKey;

// Android Restore Credentials: the public key of the restore key an OsmAnd device created after sign-in.
// A new phone that got the key with the user's data signs a challenge with it and gets its own device token.
@Repository
public interface CloudRestoreKeysRepository extends JpaRepository<CloudRestoreKey, Integer> {

	CloudRestoreKey findByCredentialid(String credentialid);

	// one restore key per app on a device: a new key replaces the old one
	@Transactional
	@Modifying
	@Query(value = "DELETE FROM user_restore_keys WHERE deviceid = :deviceid", nativeQuery = true)
	int deleteByDeviceid(int deviceid);

	@Transactional
	@Modifying
	@Query(value = "UPDATE user_restore_keys SET lastusetime = :time WHERE id = :id", nativeQuery = true)
	void updateLastUseTime(int id, Date time);

	@Entity
	@Table(name = "user_restore_keys")
	class CloudRestoreKey implements Serializable {
		@Serial
		private static final long serialVersionUID = 1L;

		@Id
		@GeneratedValue(strategy = GenerationType.IDENTITY)
		public int id;

		@Column(name = "userid")
		public int userid;

		// user_account_devices.id of the device that created the key
		@Column(name = "deviceid")
		public int deviceid;

		// base64url WebAuthn credential id
		@Column(name = "credentialid")
		public String credentialid;

		// base64 X.509 (SubjectPublicKeyInfo) EC P-256 public key
		@Column(name = "publickey")
		public String publickey;

		@Column(name = "createtime")
		@Temporal(TemporalType.TIMESTAMP)
		public Date createtime;

		@Column(name = "lastusetime")
		@Temporal(TemporalType.TIMESTAMP)
		public Date lastusetime;
	}
}
