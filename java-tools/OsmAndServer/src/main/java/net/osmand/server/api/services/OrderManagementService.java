package net.osmand.server.api.services;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.client.http.HttpResponseException;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseV2;
import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.transaction.Transactional;
import net.osmand.purchases.AppStoreOrderLookupHelper;
import net.osmand.purchases.FastSpringHelper;
import net.osmand.purchases.GoogleIAPHelper;
import net.osmand.purchases.PurchaseHelper;
import net.osmand.purchases.ReceiptValidationHelper;
import net.osmand.server.PurchasesDataLoader;
import net.osmand.server.api.repo.DeviceInAppPurchasesRepository;
import net.osmand.server.api.repo.DeviceSubscriptionsRepository;
import net.osmand.server.api.repo.OrderInfoRepository;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.controllers.pub.UserdataController;
import net.osmand.util.Algorithms;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jetbrains.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static net.osmand.purchases.UpdateSubscription.MINIMUM_WAIT_TO_REVALIDATE;
import static net.osmand.purchases.UpdateSubscription.simplifyOrderId;

@Service
public class OrderManagementService {

	@Autowired
	private CloudUsersRepository usersRepository;

	@Autowired
	private OrderInfoRepository orderInfoRepository;

	@Autowired
	private DeviceSubscriptionsRepository subscriptionsRepository;

	@Autowired
	private DeviceInAppPurchasesRepository deviceInAppPurchasesRepository;

	@Autowired
	private HttpServletRequest request;

	@Autowired
	private UserSubscriptionService userSubService;

	@Autowired
	private UserdataService userdataService;

	@Autowired
	JdbcTemplate jdbcTemplate;

	protected static final Log LOG = LogFactory.getLog(OrderManagementService.class);

	static final String MANUALLY_VALIDATED = "manually-validated";

	// the App Store limit, Google Play allows up to a year per call and gets the same one
	private static final int MAX_EXTENSION_DAYS = 90;
	// keys are Apple extendReasonCode: https://developer.apple.com/documentation/appstoreserverapi/extendreasoncode
	private static final Map<Integer, String> EXTENSION_REASONS = Map.of(
			1, "Customer satisfaction",
			3, "Service issue or outage",
			2, "Other");
	private static final String EXTEND_ACTION = "extend";
	// Apple: "you can extend the renewal date twice within a year (365 days) per customer"
	private static final int APPLE_MAX_EXTENSIONS_PER_YEAR = 2;
	private static final String RENEWAL_DATE_CHANGED = "The renewal date has changed since Preview, run Preview again";

	private final Gson gson = new Gson();

	private final AppStoreOrderLookupHelper appStoreHelper = new AppStoreOrderLookupHelper();

	// shown in the order management extension window after Preview and Extend
	public record SubscriptionExtensionResult(String state, Date expireTime, Date newExpireTime, String refusal) {
	}

	public List<AdminService.Purchase> searchPurchases(String q, int limit) {
		q = q
				.replace("\\", "\\\\")
				.replace("_",  "\\_")
				.replace("%",  "\\%");
		if (q.contains("..")) { // q.startsWith("GPA") && 
			// remove postfix
			q = q.substring(0, q.indexOf(".."));
		}
		String email = q + "%";
		String order = q + "%";
		String sku = "%" + q + "%";
		String purchaseToken = q;
		

		String sql =
				"SELECT u.email, s.sku, s.orderid, s.purchasetoken, " +
						"       s.userid, s.timestamp, " +
						"       s.starttime, s.expiretime, s.checktime, " +
						"       s.autorenewing, s.paymentstate, s.valid, " +
						"       (s.orderid = u.orderid) AS osmand_cloud, " +
						"       NULL AS purchase_time, " +
						"       COALESCE(s.starttime, s.checktime) AS sort_key " +
						"  FROM supporters_device_sub s " +
						"  LEFT JOIN user_accounts u ON u.id = s.userid " +
						" WHERE s.sku ILIKE ? " +
						"    OR u.email ILIKE ? " +
						"    OR s.orderid ILIKE ? ESCAPE '\\' " +
						"    OR s.purchasetoken = ? " +
						"UNION ALL " +
						"SELECT u.email, i.sku, i.orderid, i.purchasetoken, " +
						"       i.userid, i.timestamp, " +
						"       NULL AS starttime, NULL AS expiretime, i.checktime, " +
						"       NULL AS autorenewing, NULL AS paymentstate, i.valid, " +
						"       (i.orderid = u.orderid) AS osmand_cloud, " +
						"       i.purchase_time, " +
						"       COALESCE(i.purchase_time, i.checktime) AS sort_key " +
						"  FROM supporters_device_iap i " +
						"  LEFT JOIN user_accounts u ON u.id = i.userid " +
						" WHERE i.sku ILIKE ? " +
						"    OR u.email ILIKE ? " +
						"    OR i.orderid ILIKE ? ESCAPE '\\' " +
						"    OR i.purchasetoken = ? " +
						"ORDER BY sort_key DESC " +
						"LIMIT ?";


		Object[] params = new Object[]{
				sku,    // first s.sku
				email, // first u.email
				order, // first s.orderid
				purchaseToken,
				sku,    // i.sku
				email, // second u.email
				order, // i.orderid
				purchaseToken,
				limit
		};

		List<AdminService.Purchase> result = jdbcTemplate.query(sql, params, (rs, rowNum) -> {
			AdminService.Purchase p = new AdminService.Purchase();
			p.email = rs.getString("email");
			p.sku = rs.getString("sku");
			p.orderId = rs.getString("orderid");
			p.purchaseToken = rs.getString("purchasetoken");
			p.userId = rs.getObject("userid") != null ? rs.getInt("userid") : null;
			p.starttime = rs.getTimestamp("starttime");
			p.expiretime = rs.getTimestamp("expiretime");
			p.checktime = rs.getTimestamp("checktime");
			p.autorenewing = rs.getObject("autorenewing") != null ? rs.getBoolean("autorenewing") : null;
			p.paymentstate = rs.getObject("paymentstate") != null ? rs.getInt("paymentstate") : null;
			p.valid = rs.getObject("valid") != null ? rs.getBoolean("valid") : null;
			p.platform = PurchaseHelper.getPlatformBySku(p.sku);
			p.purchaseTime = rs.getTimestamp("purchase_time");
			p.osmandCloud = rs.getBoolean("osmand_cloud");
			CloudUsersRepository.CloudUser pu = p.userId != null ? usersRepository.findById(p.userId) : null;
			p.cloudUserInfo = pu != null ? getCloudInfo(pu) : null;
			return p;
		});

		if (result.isEmpty()) {
			List<CloudUsersRepository.CloudUser> users = usersRepository.findByEmailStartingWith(q, PageRequest.of(0, limit));
			if (users != null) {
				users.forEach(u -> {
					if (u.orderid != null) {
						List<AdminService.Purchase> found = new ArrayList<>();
						subscriptionsRepository.findByOrderId(u.orderid).forEach(s -> found.add(toPurchase(s, u)));
						deviceInAppPurchasesRepository.findByOrderId(u.orderid).forEach(i -> found.add(toPurchase(i, u)));
						if (found.isEmpty()) {
							result.add(toPurchase(u));
						} else {
							AdminService.CloudUserInfo cloudInfo = getCloudInfo(u);
							found.forEach(p -> p.cloudUserInfo = cloudInfo);
							result.addAll(found);
						}
					}
				});
			}

		}
		markLinkablePurchases(result);
		result.sort(Comparator.comparing(
				(AdminService.Purchase p) ->
						p.starttime != null
								? p.starttime
								: (p.purchaseTime != null
								? p.purchaseTime
								: p.checktime),
				Comparator.nullsLast(Comparator.naturalOrder())
		).reversed());
		return result;
	}

	private void markLinkablePurchases(List<AdminService.Purchase> purchases) {
		Set<String> ownerlessOrderIds = new HashSet<>();
		for (AdminService.Purchase p : purchases) {
			if (p.userId == null && p.orderId != null) {
				ownerlessOrderIds.add(p.orderId);
			}
		}
		if (ownerlessOrderIds.isEmpty()) {
			return;
		}
		Set<String> usedOrderIds = new HashSet<>();
		usersRepository.findByOrderidIn(ownerlessOrderIds).forEach(u -> usedOrderIds.add(u.orderid));
		for (AdminService.Purchase p : purchases) {
			p.canLinkUser = p.userId == null && p.orderId != null && !usedOrderIds.contains(p.orderId);
		}
	}

	public AdminService.CloudUserInfo getCloudInfo(CloudUsersRepository.CloudUser user) {
		AdminService.CloudUserInfo info = new AdminService.CloudUserInfo();
		info.nickname = user.nickname;
		info.tokenTime = user.tokenTime;
		info.webLinkTime = user.webLinkToken != null ? user.webLinkTime : null;
		info.regTime = user.regTime;
		UserdataController.UserFilesResults res = userdataService.generateFiles(user.id, null, false, false, Collections.emptySet());
		info.filesCount = res.totalFiles;
		return info;
	}

	public List<String> getSkus(boolean isSub, boolean isInApp, String platform, PurchasesDataLoader purchasesDataLoader) {
		if ("all".equalsIgnoreCase(platform)) {
			// return all skus from DB
			return getSkus(isSub, isInApp);
		}

		String wanted = platform.trim().toLowerCase();
		if (wanted.isEmpty()) {
			return Collections.emptyList();
		}

		if (isSub && !isInApp) {
			Map<String, PurchasesDataLoader.Subscription> subMap = purchasesDataLoader.getSubscriptions();
			return subMap.keySet().stream()
					.map(OrderManagementService::safeSku)
					.filter(Objects::nonNull)
					.filter(sku -> normalizePlatform(PurchaseHelper.getPlatformBySku(sku)).equals(wanted))
					.distinct()
					.sorted()
					.toList();
		} else if (!isSub && isInApp) {
			Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
			return inappMap.keySet().stream()
					.map(OrderManagementService::safeSku)
					.filter(Objects::nonNull)
					.filter(sku -> normalizePlatform(PurchaseHelper.getPlatformBySku(sku)).equals(wanted))
					.distinct()
					.sorted()
					.toList();
		}
		return Collections.emptyList();
	}

	private static String safeSku(String sku) {
		return (sku == null || sku.isBlank()) ? null : sku.trim();
	}

	private static String normalizePlatform(String raw) {
		if (raw == null) return "";
		String p = raw.trim().toLowerCase();
		if ("fastspring".equals(p)) return "web";
		if ("google".equals(p)) return "android";
		if ("apple".equals(p)) return "ios";
		return p;
	}

	public List<String> getSkus(boolean isSub, boolean isInApp) {
		if (isSub && !isInApp) {
			String sql = "SELECT DISTINCT sku FROM supporters_device_sub ORDER BY sku ASC";
			return jdbcTemplate.queryForList(sql, String.class);
		} else if (!isSub && isInApp) {
			String sql = "SELECT DISTINCT sku FROM supporters_device_iap ORDER BY sku ASC";
			return jdbcTemplate.queryForList(sql, String.class);
		}
		return Collections.emptyList();
	}

	public boolean orderWithSkuExists(String orderId, String sku) {
		List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subs =
				subscriptionsRepository.findByOrderId(orderId);
		if (subs != null) {
			for (var s : subs) {
				if (sku.equals(s.sku)) {
					return true;
				}
			}
		}
		List<DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase> iaps =
				deviceInAppPurchasesRepository.findByOrderId(orderId);
		if (iaps != null) {
			for (var i : iaps) {
				if (sku.equals(i.sku)) {
					return true;
				}
			}
		}
		return false;
	}

	@Transactional
	public void registerNewOrder(String email, String sku, Integer period, String interval, String orderId,
			String purchaseToken, boolean isSubscription) {
		if (isSubscription) {
			if (period == null || period <= 0 || interval == null) {
				throw new IllegalArgumentException("For subscriptions, period and interval are required");
			}
		}
		CloudUsersRepository.CloudUser pu = usersRepository.findByEmailIgnoreCase(email);
		if (pu == null) {
			throw new IllegalArgumentException("User with email “" + email + "” not found");
		}
		int userId = pu.id;

		if (isSubscription) {
			DeviceSubscriptionsRepository.SupporterDeviceSubscription s =
					new DeviceSubscriptionsRepository.SupporterDeviceSubscription();
			s.userId = userId;
			s.sku = sku;
			s.orderId = orderId;
			s.purchaseToken = purchaseToken;
			s.starttime = new Date();

			Calendar cal = Calendar.getInstance();
			cal.setTime(s.starttime);
			switch (interval.toLowerCase(Locale.ROOT)) {
				case "days":
					cal.add(Calendar.DAY_OF_MONTH, period);
					break;
				case "months":
					cal.add(Calendar.MONTH, period);
					break;
				case "years":
					cal.add(Calendar.YEAR, period);
					break;
				default:
					throw new IllegalArgumentException("Unknown interval: " + interval);
			}
			s.expiretime = cal.getTime();
			s.valid = purchaseToken.equals(MANUALLY_VALIDATED);
			s.checktime = purchaseToken.equals(MANUALLY_VALIDATED) ? new Date() : null;
			LOG.info("Registering (/orders/register) new subscription for user " + email + ", sku: " + sku + ", orderId: " + orderId);
			subscriptionsRepository.saveAndFlush(s);

			
		} else {
			DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase i =
					new DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase();
			i.userId = userId;
			i.sku = sku;
			i.orderId = orderId;
			i.purchaseToken = purchaseToken;
			i.purchaseTime = new Date();
			i.timestamp = new Date();
			i.valid = purchaseToken.equals(MANUALLY_VALIDATED);
			i.checktime = purchaseToken.equals(MANUALLY_VALIDATED) ? new Date() : null;
			LOG.info("Registering (/orders/register) new in-app purchase for user " + email + ", sku: " + sku + ", orderId: " + orderId);
			deviceInAppPurchasesRepository.saveAndFlush(i);
		}
		userSubService.verifyAndRefreshProOrderId(pu);
	}

	public List<AdminService.Purchase> findPurchaseByOrderAndSku(String orderId, String sku) {
		List<AdminService.Purchase> result = new ArrayList<>();
		List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subs =
				subscriptionsRepository.findByOrderIdAndSku(orderId, sku);
		if (subs != null) {
			subs.forEach(s -> result.add(toPurchase(s, usersRepository.findById(s.userId))));
		}
		List<DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase> iaps =
				deviceInAppPurchasesRepository.findByOrderIdAndSku(orderId, sku);
		if (iaps != null) {
			iaps.forEach(i -> result.add(toPurchase(i, usersRepository.findById(i.userId))));
		}
		return result;
	}

	public AdminService.Purchase toPurchase(CloudUsersRepository.CloudUser user) {
		AdminService.Purchase p = new AdminService.Purchase();
		p.email = user.email;
		p.orderId = user.orderid;
		p.userId = user.id;
		p.osmandCloud = user.orderid != null;
		p.cloudUserInfo = getCloudInfo(user);
		return p;
	}

	private AdminService.Purchase toPurchase(DeviceSubscriptionsRepository.SupporterDeviceSubscription s, CloudUsersRepository.CloudUser user) {
		AdminService.Purchase p = new AdminService.Purchase();
		p.email = user.email;
		p.sku = s.sku;
		p.orderId = s.orderId;
		p.purchaseToken = s.purchaseToken;
		p.userId = user.id;
		p.timestamp = s.timestamp;
		p.starttime = s.starttime;
		p.expiretime = s.expiretime;
		p.checktime = s.checktime;
		p.autorenewing = s.autorenewing;
		p.paymentstate = s.paymentstate;
		p.valid = s.valid;
		p.platform = PurchaseHelper.getPlatformBySku(s.sku);
		p.osmandCloud = s.orderId.equals(user.orderid);
		return p;
	}

	private AdminService.Purchase toPurchase(DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase i, CloudUsersRepository.CloudUser user) {
		AdminService.Purchase p = new AdminService.Purchase();
		p.email = user.email;
		p.sku = i.sku;
		p.orderId = i.orderId;
		p.purchaseToken = i.purchaseToken;
		p.userId = user.id;
		p.timestamp = i.timestamp;
		p.checktime = i.checktime;
		p.valid = i.valid;
		p.platform = PurchaseHelper.getPlatformBySku(i.sku);
		p.purchaseTime = i.purchaseTime;
		p.osmandCloud = i.orderId.equals(user.orderid);
		return p;
	}

	public List<OrderInfoRepository.OrderInfoDto> listOrderVersions(String sku, String orderId) {
		return orderInfoRepository
				.findBySkuAndOrderIdOrderByUpdateTimeDesc(sku, orderId)
				.stream()
				.map(e -> new OrderInfoRepository.OrderInfoDto(
						e.sku,
						e.orderId,
						e.updateTime,
						e.editorId,
						e.details.toString()
				)).toList();
	}


	@Transactional
	public boolean saveNewOrderVersion(String sku, String orderId, String details) {
		OrderInfoRepository.OrderInfo oi = new OrderInfoRepository.OrderInfo();
		JsonObject json = gson.fromJson(details, JsonObject.class);
		oi.sku = sku;
		oi.orderId = orderId;
		oi.updateTime = new Date();
		oi.editorId = request.getUserPrincipal().getName();
		oi.details = json;
		orderInfoRepository.saveAndFlush(oi);

		return true;
	}

	@Transactional
	public void revalidateFastspringPurchase(AdminService.Purchase purchase) {
		if (purchase == null || purchase.orderId == null || purchase.sku == null) {
			return;
		}

		boolean isSubscriptionSku = FastSpringHelper.subscriptionSkuMap.contains(purchase.sku);
		if (isSubscriptionSku) {
			resetFastSpringSubscriptionRecord(purchase);
			return;
		}

		boolean isInAppSku = FastSpringHelper.productSkuMap.contains(purchase.sku);
		if (isInAppSku) {
			resetFastSpringInAppRecord(purchase);
		}
	}

	public void resetFastSpringSubscriptionRecord(AdminService.Purchase purchase) {
		List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subs =
				subscriptionsRepository.findByOrderIdAndSku(purchase.orderId, purchase.sku);
		if (subs == null || subs.isEmpty()) {
			return;
		}
		for (DeviceSubscriptionsRepository.SupporterDeviceSubscription sub : subs) {
			sub.valid = null;
			if (shouldReset(sub.checktime)) {
				sub.checktime = null;
			}
		}
		subscriptionsRepository.saveAll(subs);
		subscriptionsRepository.flush();
	}

	private void resetFastSpringInAppRecord(AdminService.Purchase purchase) {
		List<DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase> inApps =
				deviceInAppPurchasesRepository.findByOrderIdAndSku(purchase.orderId, purchase.sku);
		if (inApps == null || inApps.isEmpty()) {
			return;
		}

		for (DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase inApp : inApps) {
			inApp.valid = null;
			if (shouldReset(inApp.checktime)) {
				inApp.checktime = null;
			}
		}
		deviceInAppPurchasesRepository.saveAll(inApps);
		deviceInAppPurchasesRepository.flush();
	}

	private boolean shouldReset(Date checkTime) {
		if (checkTime == null) {
			return false;
		}
		return (System.currentTimeMillis() - checkTime.getTime()) <= MINIMUM_WAIT_TO_REVALIDATE;
	}

	@Transactional
	public boolean updatePurchaseValidation(String orderId, String sku, boolean valid, int userId) {
		if (orderId == null || orderId.isBlank() || sku == null || sku.isBlank()) {
			return false;
		}
		boolean updated = updatePurchase(orderId, sku,
				sub -> {
					validateOwner(userId, sub.userId);
					sub.valid = valid;
				},
				iap -> {
					validateOwner(userId, iap.userId);
					iap.valid = valid;
				});
		if (updated) {
			verifyAndRefreshProForUserId(userId);
		}
		return updated;
	}

	@Transactional
	public void linkPurchaseToUser(String orderId, String sku, int userId) {
		CloudUsersRepository.CloudUser pu = usersRepository.findById(userId);
		if (pu == null) {
			throw new IllegalArgumentException("User with id " + userId + " not found");
		}
		CloudUsersRepository.CloudUser orderOwner =
				usersRepository.findFirstByOrderidAndEmailNotIgnoreCaseOrderByIdAsc(orderId, pu.email);
		if (orderOwner != null) {
			throw new IllegalArgumentException("Order ID “" + orderId + "” is already used by user " + orderOwner.id);
		}
		boolean linked = updatePurchase(orderId, sku,
				sub -> {
					checkNotLinked(sub.userId);
					sub.userId = userId;
				},
				iap -> {
					checkNotLinked(iap.userId);
					iap.userId = userId;
				});
		if (!linked) {
			throw new IllegalArgumentException("Order ID “" + orderId + "” not found");
		}
		userSubService.verifyAndRefreshProOrderId(pu);
	}

	public SubscriptionExtensionResult previewSubscriptionExtension(String orderId, String sku, int days) throws IOException {
		checkExtensionDays(days);

		return requestExtension(findSubscription(orderId, sku), days, null, null, true);
	}

	// saved to the order's Info history
	private record SubscriptionExtensionLog(String action, int days, String reason, String note, String expireTime,
	                                        String newExpireTime) {
	}

	public SubscriptionExtensionResult extendSubscription(String orderId, String sku, int days, int reasonCode, String note,
	                                                      long previewedExpireTime) throws IOException {
		checkExtensionDays(days);
		String reason = EXTENSION_REASONS.get(reasonCode);
		if (reason == null) {
			throw new IllegalArgumentException("Unknown reason: " + reasonCode);
		}
		if (Algorithms.isBlank(note)) {
			throw new IllegalArgumentException("Note is required");
		}

		DeviceSubscriptionsRepository.SupporterDeviceSubscription sub = findSubscription(orderId, sku);
		SubscriptionExtensionResult extension = requestExtension(sub, days, reasonCode, previewedExpireTime, false);
		if (extension.refusal() != null) {
			throw new IllegalArgumentException(extension.refusal());
		}

		try {
			SubscriptionExtensionLog extensionLog = new SubscriptionExtensionLog(EXTEND_ACTION, days, reason, note.trim(),
					extension.expireTime().toInstant().toString(), extension.newExpireTime().toInstant().toString());
			saveNewOrderVersion(sku, orderId, gson.toJson(extensionLog));
			// the store's new date reaches this row only with the next subscription check
			if (sub.expiretime == null || sub.expiretime.before(extension.newExpireTime())) {
				sub.expiretime = extension.newExpireTime();
				sub.valid = System.currentTimeMillis() < extension.newExpireTime().getTime();
				subscriptionsRepository.saveAndFlush(sub);
			}
			if (sub.userId != null) {
				verifyAndRefreshProForUserId(sub.userId);
			}
		} catch (RuntimeException e) {
			throw new IllegalStateException("The store extended the subscription, but saving it here failed: " + e, e);
		}

		return extension;
	}

	private static void checkExtensionDays(int days) {
		if (days < 1 || days > MAX_EXTENSION_DAYS) {
			throw new IllegalArgumentException("Days must be from 1 to " + MAX_EXTENSION_DAYS);
		}
	}

	private static IOException noAnswerAfterExtension(String store) {
		return new IOException(store + " did not answer in time, the extension may have been applied: check the renewal date before trying again");
	}

	private DeviceSubscriptionsRepository.SupporterDeviceSubscription findSubscription(String orderId, String sku) {
		List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subs = subscriptionsRepository.findByOrderIdAndSku(orderId, sku);
		if (subs.size() != 1) {
			throw new IllegalArgumentException("Subscription “" + sku + " / " + orderId + "” not found");
		}

		return subs.get(0);
	}

	private SubscriptionExtensionResult requestExtension(DeviceSubscriptionsRepository.SupporterDeviceSubscription sub, int days,
	                                                     Integer appleReasonCode, Long previewedExpireTime, boolean dryRun) throws IOException {
		if (MANUALLY_VALIDATED.equals(sub.purchaseToken)) {
			throw new IllegalArgumentException("A manually registered purchase is not in the store, it can't be extended");
		}
		String platform = PurchaseHelper.getPlatformBySku(sub.sku);
		if (PurchaseHelper.PLATFORM_GOOGLE.equals(platform)) {
			return requestGoogleExtension(sub, days, previewedExpireTime, dryRun);
		}
		if (PurchaseHelper.PLATFORM_APPLE.equals(platform)) {
			return requestAppleExtension(sub, days, appleReasonCode, previewedExpireTime, dryRun);
		}

		throw new IllegalArgumentException("Only Google Play and App Store subscriptions can be extended");
	}

	private SubscriptionExtensionResult requestGoogleExtension(DeviceSubscriptionsRepository.SupporterDeviceSubscription sub, int days,
	                                                           Long previewedExpireTime, boolean dryRun) throws IOException {
		GoogleIAPHelper googleIAPHelper = userSubService.getGoogleIAPHelper();
		if (googleIAPHelper == null) {
			throw new IllegalStateException("Google Play Developer API is not configured on the server");
		}
		SubscriptionPurchaseV2 subscription;
		try {
			subscription = googleIAPHelper.getSubscription(sub.sku, sub.purchaseToken);
		} catch (HttpResponseException e) {
			throw new IOException("Google Play: " + getGoogleErrorMessage(e));
		}
		String state = subscription.getSubscriptionState();
		Long expiryTime = GoogleIAPHelper.getExpiryTime(subscription, sub.sku);
		if (expiryTime == null) {
			throw new IOException("Google Play has no " + sub.sku + " in this purchase");
		}
		String stateName = state != null ? state.replace("SUBSCRIPTION_STATE_", "").toLowerCase(Locale.ROOT) : null;
		Date expireTime = new Date(expiryTime);
		String googleOrderId = GoogleIAPHelper.getOrderId(subscription, sub.sku);
		// absent until the first payment
		if (googleOrderId != null && !sub.orderId.equals(simplifyOrderId(googleOrderId))) {
			return new SubscriptionExtensionResult(stateName, expireTime, null,
					"The purchase token belongs to another Google Play order: " + googleOrderId);
		}
		if ("SUBSCRIPTION_STATE_EXPIRED".equals(state)) {
			return new SubscriptionExtensionResult(stateName, expireTime, null,
					"The subscription has expired or was refunded, it can't be extended");
		}
		if (previewedExpireTime != null && !previewedExpireTime.equals(expiryTime)) {
			return new SubscriptionExtensionResult(stateName, expireTime, null, RENEWAL_DATE_CHANGED);
		}
		long newExpiryTime = expiryTime + TimeUnit.DAYS.toMillis(days);
		Long extendedExpiryTime;
		try {
			extendedExpiryTime = googleIAPHelper.extendSubscription(sub.sku, sub.purchaseToken, subscription.getEtag(), days, dryRun);
		} catch (HttpResponseException e) {
			String error = "Google Play: " + getGoogleErrorMessage(e);
			if (!dryRun) {
				throw new IOException(error);
			}

			return new SubscriptionExtensionResult(stateName, expireTime, null, error);
		} catch (SocketTimeoutException e) {
			if (dryRun) {
				throw e;
			}
			throw noAnswerAfterExtension("Google Play");
		}
		// Google doesn't document the answer of a validateOnly call
		if (!dryRun && extendedExpiryTime != null) {
			newExpiryTime = extendedExpiryTime;
		}

		return new SubscriptionExtensionResult(stateName, expireTime, new Date(newExpiryTime), null);
	}

	// the exception message has the purchase token in the request url, the status and the details do not
	private static String getGoogleErrorMessage(HttpResponseException e) {
		if (e instanceof GoogleJsonResponseException jsonException && jsonException.getDetails() != null) {
			return e.getStatusCode() + " " + jsonException.getDetails().getMessage();
		}

		return e.getStatusCode() + " " + e.getStatusMessage();
	}

	private SubscriptionExtensionResult requestAppleExtension(DeviceSubscriptionsRepository.SupporterDeviceSubscription sub, int days,
	                                                          Integer reasonCode, Long previewedExpireTime, boolean dryRun) throws IOException {
		JsonObject receipt = userSubService.loadIosReceipt(sub);
		if (receipt == null) {
			throw new IOException("Apple did not answer or rejected the receipt of this subscription");
		}
		ReceiptValidationHelper.InAppReceipt transaction = getLatestTransaction(receipt, sub.sku, sub.orderId);
		if (transaction == null) {
			throw new IOException("Apple's receipt has no " + sub.sku + " for this subscription");
		}
		long expiryTime = getExpiryTime(transaction);
		Date expireTime = new Date(expiryTime);
		String state = getAppleState(transaction);
		String refusal = getAppleRefusal(receipt, transaction, sub.sku, sub.orderId);
		if (refusal != null) {
			return new SubscriptionExtensionResult(state, expireTime, null, refusal);
		}
		if (previewedExpireTime != null && !previewedExpireTime.equals(expiryTime)) {
			return new SubscriptionExtensionResult(state, expireTime, null, RENEWAL_DATE_CHANGED);
		}
		long newExpiryTime = expiryTime + TimeUnit.DAYS.toMillis(days);
		if (!dryRun) {
			Long effectiveDate;
			try {
				effectiveDate = appStoreHelper.extendSubscription(sub.orderId, days, reasonCode);
			} catch (SocketTimeoutException e) {
				throw noAnswerAfterExtension("Apple");
			}
			if (effectiveDate != null) {
				newExpiryTime = effectiveDate;
			}
		}

		return new SubscriptionExtensionResult(state, expireTime, new Date(newExpiryTime), null);
	}

	@Nullable
	private static ReceiptValidationHelper.InAppReceipt getLatestTransaction(JsonObject receipt, String sku, String orderId) {
		ReceiptValidationHelper.InAppReceipt latest = null;
		for (ReceiptValidationHelper.InAppReceipt transaction : ReceiptValidationHelper.parseInAppReceipts(receipt)) {
			if (sku.equals(transaction.getProductId()) && orderId.equals(transaction.getOrderId())
					&& (latest == null || getExpiryTime(transaction) > getExpiryTime(latest))) {
				latest = transaction;
			}
		}

		return latest;
	}

	private static long getExpiryTime(ReceiptValidationHelper.InAppReceipt transaction) {
		return Long.parseLong(transaction.fields.get(ReceiptValidationHelper.FIELD_EXPIRES_DATE_MS));
	}

	private static boolean isExpired(ReceiptValidationHelper.InAppReceipt transaction) {
		return getExpiryTime(transaction) < System.currentTimeMillis();
	}

	private static String getAppleState(ReceiptValidationHelper.InAppReceipt transaction) {
		if (isExpired(transaction)) {
			return "expired";
		}
		if (Boolean.FALSE.equals(transaction.autoRenew)) {
			return "canceled";
		}

		return "active";
	}

	// https://developer.apple.com/documentation/appstoreserverapi/extending-the-renewal-date-for-auto-renewable-subscriptions
	@Nullable
	private String getAppleRefusal(JsonObject receipt, ReceiptValidationHelper.InAppReceipt transaction, String sku, String orderId) {
		if (isExpired(transaction)) {
			return "The subscription has expired, it can't be extended";
		}
		if (transaction.fields.containsKey("cancellation_date_ms")) {
			return "The subscription was refunded, it can't be extended";
		}
		JsonElement environment = receipt.get("environment");
		if (environment != null && "Sandbox".equals(environment.getAsString())) {
			return "Apple sandbox purchases can't be extended";
		}
		if ("true".equals(transaction.fields.get("is_trial_period"))) {
			return "Apple doesn't extend a subscription during a free trial";
		}
		if (countRecentExtensions(sku, orderId) >= APPLE_MAX_EXTENSIONS_PER_YEAR) {
			return "Apple allows two extensions within 365 days";
		}

		return null;
	}

	private long countRecentExtensions(String sku, String orderId) {
		long since = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(365);

		// an edited copy of an extension record keeps its new date
		return orderInfoRepository.findBySkuAndOrderIdOrderByUpdateTimeDesc(sku, orderId).stream()
				.filter(oi -> oi.updateTime != null && oi.updateTime.getTime() > since && isExtensionRecord(oi))
				.map(oi -> oi.details.get("newExpireTime"))
				.distinct()
				.count();
	}

	private static boolean isExtensionRecord(OrderInfoRepository.OrderInfo oi) {
		JsonElement action = oi.details != null ? oi.details.get("action") : null;

		return action != null && action.isJsonPrimitive() && EXTEND_ACTION.equals(action.getAsString());
	}

	private boolean updatePurchase(String orderId, String sku,
	                               Consumer<DeviceSubscriptionsRepository.SupporterDeviceSubscription> updateSub,
	                               Consumer<DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase> updateIap) {
		List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subs =
				subscriptionsRepository.findByOrderIdAndSku(orderId, sku);
		if (!subs.isEmpty()) {
			if (subs.size() != 1) {
				return false;
			}
			DeviceSubscriptionsRepository.SupporterDeviceSubscription sub = subs.get(0);
			updateSub.accept(sub);
			subscriptionsRepository.saveAndFlush(sub);
			return true;
		}
		List<DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase> iaps =
				deviceInAppPurchasesRepository.findByOrderIdAndSku(orderId, sku);
		if (iaps.size() != 1) {
			return false;
		}
		DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase iap = iaps.get(0);
		updateIap.accept(iap);
		deviceInAppPurchasesRepository.saveAndFlush(iap);
		return true;
	}

	private void checkNotLinked(Integer purchaseUserId) {
		if (purchaseUserId != null) {
			throw new IllegalArgumentException("Purchase is already linked to user " + purchaseUserId);
		}
	}

	private void validateOwner(int cloudUserId, int userId) {
		if (!Objects.equals(userId, cloudUserId)) {
			throw new ResponseStatusException(HttpStatus.FORBIDDEN);
		}
	}

	private void verifyAndRefreshProForUserId(int userId) {
		CloudUsersRepository.CloudUser pu = usersRepository.findById(userId);
		if (pu != null) {
			userSubService.verifyAndRefreshProOrderId(pu);
		}
	}
}

