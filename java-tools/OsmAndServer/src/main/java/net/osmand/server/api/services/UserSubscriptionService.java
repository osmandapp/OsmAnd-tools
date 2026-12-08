package net.osmand.server.api.services;

import java.io.IOException;
import java.util.*;
import java.util.Map.Entry;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.Gson;
import net.osmand.purchases.*;
import net.osmand.server.PurchasesDataLoader;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.repo.DeviceInAppPurchasesRepository;
import net.osmand.server.api.repo.DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

import com.google.api.services.androidpublisher.AndroidPublisher;
import com.google.api.services.androidpublisher.AndroidPublisher.Purchases.Subscriptions;
import com.google.api.services.androidpublisher.model.SubscriptionPurchase;
import com.google.gson.JsonObject;

import net.osmand.purchases.ReceiptValidationHelper.ReceiptResult;
import net.osmand.purchases.AmazonIAPHelper.AmazonSubscription;
import net.osmand.purchases.HuaweiIAPHelper.HuaweiSubscription;
import net.osmand.server.api.repo.DeviceSubscriptionsRepository;
import net.osmand.server.api.repo.DeviceSubscriptionsRepository.SupporterDeviceSubscription;
import net.osmand.util.Algorithms;
import org.springframework.transaction.annotation.Transactional;

import static net.osmand.purchases.PurchaseHelper.PLATFORM_KEY;
import static net.osmand.server.api.services.OrderManagementService.MANUALLY_VALIDATED;
import static net.osmand.server.api.services.UserdataService.MAXIMUM_ACCOUNT_SIZE;
import static net.osmand.server.api.services.UserdataService.MAXIMUM_FREE_ACCOUNT_SIZE;
import static net.osmand.server.controllers.pub.SubscriptionController.*;

@Service
public class UserSubscriptionService {

	public static final String OSMAND_PRO_ANDROID_SUBSCRIPTION = UpdateSubscription.OSMAND_PRO_ANDROID_SUBSCRIPTION_PREFIX;
	public static final String OSMAND_PROMO_SUBSCRIPTION = "promo_";

	private static final String GOOGLE_PACKAGE_NAME = UpdateSubscription.GOOGLE_PACKAGE_NAME;
	private static final String GOOGLE_PACKAGE_NAME_FREE = UpdateSubscription.GOOGLE_PACKAGE_NAME_FREE;
	public static final String OSMAND_PRO_IOS_SUBSCRIPTION = UpdateSubscription.OSMAND_PRO_IOS_SUBSCRIPTION_PREFIX;

	private static final String PLATFORM_WEB_NAME_FASTSPRING = "OsmAnd Web (FastSpring)";
	private static final String PLATFORM_WEB_NAME_GOOGLE = "Google Play";
	private static final String PLATFORM_WEB_NAME_APPLE = "Apple App Store";
	private static final String PLATFORM_WEB_NAME_HUAWEI = "Huawei AppGallery";
	private static final String PLATFORM_WEB_NAME_AMAZON = "Amazon";

	private static final String ACCOUNT_KEY = "account";
	private static final String FREE_ACCOUNT = "Free";
	private static final String MAPS_PLUS_KEY = "mapsPlus";
	private static final String MAX_ACCOUNT_SIZE = "maxAccSize";
	private static final String PURCHASE_NAME_KEY = "name";
	private static final String PURCHASE_STORE_KEY = "store";
	private static final String BILLING_DATE_KEY = "billingDate";
	private static final String PURCHASE_TYPE_KEY = "type";
	private static final String PURCHASE_TYPE_ONE_TIME = "one-time";
	private static final String START_TIME_KEY = "start_time";
	private static final String EXPIRE_TIME_KEY = "expire_time";
	private static final String VALID_KEY = "valid";
	private static final String STATE_KEY = "state";
	private static final String PURCHASE_TIME_KEY = "purchaseTime";
	private static final String SUBSCRIPTIONS_KEY = "subscriptions";
	private static final String IN_APP_PURCHASES_KEY = "inAppPurchases";

	private static final Log LOG = LogFactory.getLog(UserSubscriptionService.class);

	@Value("${google.androidPublisher.clientSecret}")
	protected String clientSecretFile;

	@Autowired
	protected DeviceSubscriptionsRepository subscriptionsRepo;

	@Autowired
	protected DeviceInAppPurchasesRepository inAppPurchasesRepo;

	@Autowired
	protected CloudUsersRepository usersRepository;

	@Autowired
	protected PurchasesDataLoader purchasesDataLoader;

	@Autowired
	private PromoService promoService;

	@Autowired
	private EmailSenderService emailSender;

	Gson gson = new Gson();

	private AndroidPublisher androidPublisher;
	private HuaweiIAPHelper huaweiIAPHelper;
	private AmazonIAPHelper amazonIAPHelper;


	// returns null if ok
	public String checkOrderIdPro(String orderid) {
		Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
		Map<String, PurchasesDataLoader.Subscription> subMap = purchasesDataLoader.getSubscriptions();
		if (Algorithms.isEmpty(orderid)) {
			return null;
		}
		String errorMsg;
		String subErr = isProSubscriptionValid(orderid, subMap);
		if (subErr == null) {
			return null;
		}
		errorMsg = subErr;
		String inappErr = isProInappValid(orderid, inappMap);
		if (inappErr != null) {
			errorMsg += "; " + inappErr;
		}
		return errorMsg;
	}

	private String isProSubscriptionValid(String orderid, Map<String, PurchasesDataLoader.Subscription> subMap) {
		List<SupporterDeviceSubscription> lst = subscriptionsRepo.findByOrderId(orderid);
		for (SupporterDeviceSubscription s : lst) {
			PurchasesDataLoader.Subscription subBaseData = subMap.get(s.sku);
			boolean isProSku = subBaseData != null && subBaseData.isPro();
			if (!s.sku.contains(OSMAND_PROMO_SUBSCRIPTION) && !isProSku) {
				LOG.info("Subscription sku is not pro: " + s.sku);
				return "subscription is not pro: " + s.sku;
			}
			return isSubscriptionValid(s);
		}
		return "no subscription present";
	}

	@Nullable
	private String isSubscriptionValid(SupporterDeviceSubscription s) {
		String platform = PurchaseHelper.getPlatformBySku(s.sku);
		// s.sku could be checked for pro
		if (s.expiretime == null || s.expiretime.getTime() < System.currentTimeMillis() || s.checktime == null) {
			if (s.sku.contains(OSMAND_PROMO_SUBSCRIPTION) || (s.purchaseToken != null && s.purchaseToken.equals(MANUALLY_VALIDATED))) {
				// no need to revalidate
			} else if (platform.equalsIgnoreCase(PLATFORM_GOOGLE)) {
				s = revalidateGoogleSubscription(s);
			} else if (platform.equalsIgnoreCase(PLATFORM_HUAWEI)) {
				s = revalidateHuaweiSubscription(s);
			} else if (platform.equalsIgnoreCase(PLATFORM_AMAZON)) {
				s = revalidateAmazonSubscription(s);
			} else if (platform.equalsIgnoreCase(PLATFORM_APPLE)) {
				s = revalidateiOSSubscription(s);
			} else if (platform.equalsIgnoreCase(PLATFORM_FASTSPRING)) {
				s = revalidateFastSpringSubscription(s);
			} else {
				return "subscription is not eligible for OsmAnd Cloud";
			}
		}
		if (s.valid == null || !s.valid) {
			return "no valid subscription present";
		} else {
			if (s.expiretime != null && s.expiretime.getTime() > System.currentTimeMillis()) {
				return null;
			} else {
				return "subscription is expired or not validated yet";
			}
		}
	}

	private boolean hasValidMapsPurchase(List<SupporterDeviceSubscription> subscriptions,
	                                     List<SupporterDeviceInAppPurchase> inApps,
	                                     Map<String, PurchasesDataLoader.Subscription> subMap,
	                                     Map<String, PurchasesDataLoader.InApp> inappMap) {
		for (SupporterDeviceInAppPurchase p : inApps) {
			PurchasesDataLoader.InApp inAppBaseData = inappMap.get(p.sku);
			if (inAppBaseData != null && inAppBaseData.isMaps() && Boolean.TRUE.equals(p.valid)) {
				return true;
			}
		}
		return subscriptions.stream()
				.filter(s -> Boolean.TRUE.equals(s.valid) && subMap.get(s.sku) != null && subMap.get(s.sku).isMaps())
				.max(Comparator.comparing(s -> s.expiretime != null ? s.expiretime : new Date(0)))
				.map(s -> isSubscriptionValid(s) == null)
				.orElse(false);
	}

	private String isProInappValid(String orderid, Map<String, PurchasesDataLoader.InApp> inappMap) {
		List<SupporterDeviceInAppPurchase> lst = inAppPurchasesRepo.findByOrderId(orderid);
		return lst.stream()
				.findFirst()
				.map(p -> isProInappValid(p, inappMap))
				.orElse("no inapp purchase present");
	}

	public String isProInappValid(SupporterDeviceInAppPurchase p, Map<String, PurchasesDataLoader.InApp> inappMap) {
		PurchasesDataLoader.InApp inAppBaseData = inappMap.get(p.sku);
		if (inAppBaseData == null) {
			LOG.info("No in-app purchase data found for sku: " + p.sku);
			return "inapp purchase data not found";
		}
		PurchasesDataLoader.InApp.InAppProFeatures proFeatures = inAppBaseData.getProFeatures();
		if (proFeatures == null || proFeatures.expire() == null) {
			return "inapp is not eligible for OsmAnd Cloud";
		}
		if (p.valid == null || !p.valid) {
			return "no valid inapp purchase present";
		} else {
			Date expireTime = inAppBaseData.getExpireDate(p.purchaseTime);
			if (expireTime != null && expireTime.getTime() > System.currentTimeMillis()) {
				return null;
			} else {
				return "inapp purchase is expired or not validated yet";
			}
		}
	}

	public long latestProExpiry(CloudUsersRepository.CloudUser user) {
		List<SupporterDeviceSubscription> subscriptions = new ArrayList<>(subscriptionsRepo.findAllByUserId(user.id));
		List<SupporterDeviceInAppPurchase> inApps = new ArrayList<>(inAppPurchasesRepo.findByUserId(user.id));
		// TODO orderid will be removed soon, Pro will be computed by a method
		if (!Algorithms.isEmpty(user.orderid)) {
			subscriptions.addAll(subscriptionsRepo.findByOrderId(user.orderid));
			inApps.addAll(inAppPurchasesRepo.findByOrderId(user.orderid));
		}
		long last = 0;
		Map<String, PurchasesDataLoader.Subscription> subMap = purchasesDataLoader.getSubscriptions();
		for (SupporterDeviceSubscription s : subscriptions) {
			boolean isPro = s.sku != null && (s.sku.contains(OSMAND_PROMO_SUBSCRIPTION)
					|| (subMap.get(s.sku) != null && subMap.get(s.sku).isPro()));
			if (isPro && s.expiretime != null) {
				last = Math.max(last, s.expiretime.getTime());
			}
		}
		Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
		for (SupporterDeviceInAppPurchase p : inApps) {
			Date expire = getInappExpireTime(p, inappMap);
			if (expire != null) {
				last = Math.max(last, expire.getTime());
			}
		}
		return last;
	}

	public Date getInappExpireTime(SupporterDeviceInAppPurchase p, Map<String, PurchasesDataLoader.InApp> inappMap) {
		PurchasesDataLoader.InApp inAppBaseData = inappMap.get(p.sku);
		if (inAppBaseData == null) {
			LOG.info("No in-app purchase data found for sku: " + p.sku);
			return null;
		}
		return inAppBaseData.getExpireDate(p.purchaseTime);
	}

	public String verifyAndRefreshProOrderId(CloudUsersRepository.CloudUser pu) {
		if (Algorithms.isEmpty(pu.orderid)) {
			updateOrderId(pu);
		}
		String errorMsg = checkOrderIdPro(pu.orderid);
		if (errorMsg != null) {
			boolean updated = updateSubscriptionUserId(pu);
			if (!updated) {
				updateInAppPurchaseUserId(pu);
			}
			updated = updateOrderId(pu);
			if (updated) {
				return null;
			}
		}
		return errorMsg;
	}

	private SupporterDeviceSubscription revalidateGoogleSubscription(SupporterDeviceSubscription s) {
		if (!Algorithms.isEmpty(clientSecretFile)) {
			if (androidPublisher == null) {
				try {
					// watch first time you need to open special url on web server
					this.androidPublisher = UpdateSubscription.getPublisherApi(clientSecretFile);
				} catch (Exception e) {
					LOG.error("Error configuring android publisher api: " + e.getMessage(), e);
				}
			}
		}
		if (androidPublisher != null) {
			try {
				Subscriptions subs = androidPublisher.purchases().subscriptions();
				SubscriptionPurchase subscription;
				if (s.sku.contains("_free_")) {
					subscription = subs.get(GOOGLE_PACKAGE_NAME_FREE, s.sku, s.purchaseToken).execute();
				} else {
					subscription = subs.get(GOOGLE_PACKAGE_NAME, s.sku, s.purchaseToken).execute();
				}
				if (subscription != null) {
					if (s.expiretime == null || s.expiretime.getTime() < subscription.getExpiryTimeMillis()) {
						s.expiretime = new Date(subscription.getExpiryTimeMillis());
						// s.checktime = new Date(); // don't set checktime let jenkins do its job
						s.valid = System.currentTimeMillis() < subscription.getExpiryTimeMillis();
						subscriptionsRepo.save(s);
					}
				}
			} catch (IOException e) {
				LOG.error(String.format("Error retrieving android publisher subscription %s - %s: %s",
						s.sku, s.orderId, e.getMessage()), e);
			}
		}
		return s;
	}

	private SupporterDeviceSubscription revalidateHuaweiSubscription(SupporterDeviceSubscription s) {
		if (huaweiIAPHelper == null) {
			huaweiIAPHelper = new HuaweiIAPHelper();
		}
		try {
			if (s.orderId == null) {
				return s;
			}
			HuaweiSubscription subscription = huaweiIAPHelper.getHuaweiSubscription(s.orderId, s.purchaseToken);
			if (subscription != null) {
				if (s.expiretime == null || s.expiretime.getTime() < subscription.expirationDate) {
					s.expiretime = new Date(subscription.expirationDate);
					// s.checktime = new Date(); // don't set checktime let jenkins do its job
					s.valid = System.currentTimeMillis() < subscription.expirationDate;
					subscriptionsRepo.save(s);
				}
			}
		} catch (IOException e) {
			LOG.error(String.format("Error retrieving huawei subscription %s - %s: %s",
					s.sku, s.orderId, e.getMessage()), e);
		}
		return s;
	}

	private SupporterDeviceSubscription revalidateAmazonSubscription(SupporterDeviceSubscription s) {
		if (amazonIAPHelper == null) {
			amazonIAPHelper = new AmazonIAPHelper();
		}
		try {
			if (s.orderId == null) {
				return s;
			}
			AmazonSubscription subscription = amazonIAPHelper.getAmazonSubscription(s.orderId, s.purchaseToken);
			if (subscription != null) {
				if (s.expiretime == null || s.expiretime.getTime() < subscription.renewalDate) {
					s.expiretime = new Date(subscription.renewalDate);
					// s.checktime = new Date(); // don't set checktime let jenkins do its job
					s.valid = System.currentTimeMillis() < subscription.renewalDate;
					subscriptionsRepo.save(s);
				}
			}
		} catch (IOException e) {
			LOG.error(String.format("Error retrieving amazon subscription %s - %s: %s",
					s.sku, s.orderId, e.getMessage()), e);
		}
		return s;
	}

	public SupporterDeviceSubscription revalidateiOSSubscription(SupporterDeviceSubscription s) {
		ReceiptValidationHelper receiptValidationHelper = new ReceiptValidationHelper();
		String purchaseToken = s.purchaseToken;
		try {
			ReceiptResult loadReceipt = receiptValidationHelper.loadReceipt(purchaseToken, false);
			if (loadReceipt.error == ReceiptValidationHelper.SANDBOX_ERROR_CODE_TEST) {
				loadReceipt = receiptValidationHelper.loadReceipt(purchaseToken, true);
			}
			if (loadReceipt.result) {
				JsonObject receiptObj = loadReceipt.response;
				SubscriptionPurchase subscription = null;
				subscription = UpdateSubscription.parseIosSubscription(s.sku, s.orderId,
						s.introcycles == null ? 0 : s.introcycles, receiptObj);
				if (subscription != null
						&& (s.expiretime == null || s.expiretime.getTime() < subscription.getExpiryTimeMillis())) {
					s.expiretime = new Date(subscription.getExpiryTimeMillis());
					// s.checktime = new Date(); // don't set checktime let jenkins do its job
					s.valid = System.currentTimeMillis() < subscription.getExpiryTimeMillis();
					subscriptionsRepo.save(s);
				}
			}
		} catch (RuntimeException e) {
			LOG.error(String.format("Error retrieving ios subscription %s - %s: %s", s.sku, s.orderId, e.getMessage()),
					e);
		}
		return s;
	}

	public SupporterDeviceSubscription revalidateFastSpringSubscription(SupporterDeviceSubscription s) {
		return revalidateFastSpringSubscription(s, System.currentTimeMillis());
	}

	public SupporterDeviceSubscription revalidateFastSpringSubscription(SupporterDeviceSubscription s, long now) {
		// Don't validate if subscription is less than 15 minutes old
		if (s.timestamp != null && FastSpringHelper.isTooEarlyToValidate(s.timestamp.getTime(), now)) {
			long timeSincePurchase = now - s.timestamp.getTime();
			LOG.info(String.format("FastSpring subscription %s - %s is too recent (%d minutes old), skipping validation",
					s.sku, s.orderId, timeSincePurchase / (60 * 1000)));
			return s;
		}

		try {
			FastSpringHelper.FastSpringSubscription fsSub = FastSpringHelper.getSubscriptionByOrderIdAndSku(s.orderId, s.sku);
			if (fsSub != null) {
				applyFastSpringSubscription(s, fsSub, now);
				subscriptionsRepo.save(s);
			}
		} catch (IOException e) {
			LOG.error(String.format("Error retrieving fastspring subscription %s - %s: %s", s.sku, s.orderId, e.getMessage()), e);
		}
		return s;
	}

	public void applyFastSpringSubscription(SupporterDeviceSubscription s, FastSpringHelper.FastSpringSubscription fsSub, long now) {
		if (!Boolean.TRUE.equals(fsSub.active)) {
			// deactivated on FastSpring side: period ended after cancel, refund with cancellation, chargeback
			LOG.info(String.format("FastSpring subscription %s - %s is not active (state %s)", s.sku, s.orderId, fsSub.state));
			s.valid = false;
			s.autorenewing = false;
			if (fsSub.deactivationDate != null && (s.expiretime == null || fsSub.deactivationDate < s.expiretime.getTime())) {
				s.expiretime = new Date(fsSub.deactivationDate);
			}
			if (s.kind == null || s.kind.isEmpty()) {
				s.kind = UpdateSubscription.EXPIRED_STATE; // refund and chargeback keep their own kind
			}
		} else if (FastSpringHelper.KIND_REFUND.equals(s.kind) || FastSpringHelper.KIND_CHARGEBACK.equals(s.kind)) {
			// the money is already back, FastSpring keeps such a subscription active until it deactivates
			LOG.info(String.format("FastSpring subscription %s - %s stays revoked (%s), state %s", s.sku, s.orderId, s.kind, fsSub.state));
		} else {
			// canceled stays active until deactivationDate; FastSpring date replaces the hook estimate
			Long expiry = fsSub.getExpiryTime();
			if (expiry != null) {
				s.expiretime = new Date(expiry);
			}
			if (s.expiretime == null) {
				LOG.error(String.format("FastSpring subscription %s - %s has no expiretime (state %s)", s.sku, s.orderId, fsSub.state));
			} else {
				s.valid = !UpdateSubscription.isExpired(s.expiretime.getTime(), fsSub.isAutoRenewing(), now);
			}
			s.autorenewing = fsSub.isAutoRenewing();
		}
	}

	public boolean updateOrderId(CloudUsersRepository.CloudUser pu) {
		// get the latest subscription
		String subOrderId = null;
		List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subscriptions = subscriptionsRepo.findAllByUserId(pu.id);
		if (subscriptions != null && !subscriptions.isEmpty()) {
			Map<String, PurchasesDataLoader.Subscription> subMap = purchasesDataLoader.getSubscriptions();
			Optional<SupporterDeviceSubscription> maxExpiryValid = subscriptions.stream()
					.filter(s -> s.valid != null && s.valid)
					.filter(s -> s.sku.contains(OSMAND_PROMO_SUBSCRIPTION) || (subMap.get(s.sku) != null && subMap.get(s.sku).isPro()))
					.max(Comparator.comparing(
							(DeviceSubscriptionsRepository.SupporterDeviceSubscription s) ->
									s.expiretime != null ? s.expiretime : new Date(0)
					).thenComparing(
							s -> s.starttime != null ? s.starttime : new Date(0)
					));
			if (maxExpiryValid.isPresent()) {
				DeviceSubscriptionsRepository.SupporterDeviceSubscription subscription = maxExpiryValid.get();
				if (subscription.orderId != null) {
					subOrderId = subscription.orderId;
				}
			}
		}
		List<SupporterDeviceInAppPurchase> inApps = inAppPurchasesRepo.findByUserId(pu.id);
		Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
		if (inApps != null && !inApps.isEmpty()) {
			for (SupporterDeviceInAppPurchase p : inApps) {
				if (isProInappValid(p, inappMap) == null) {
					subOrderId = p.orderId;
				}
			}
		}
		if (subOrderId != null) {
			pu.orderid = subOrderId;
			LOG.info("Updated orderId for user " + EmailSenderService.shortenEmail(pu.email) + " " + pu.orderid);
			usersRepository.saveAndFlush(pu);
			return true;
		}
		LOG.info("Empty update orderId for user " + EmailSenderService.shortenEmail(pu.email));
		return false;
	}

	public boolean updateSubscriptionUserId(CloudUsersRepository.CloudUser pu) {
		if (pu.orderid == null) {
			return false;
		}
		List<SupporterDeviceSubscription> subscriptionList = subscriptionsRepo.findByOrderId(pu.orderid);
		if (subscriptionList != null && !subscriptionList.isEmpty()) {
			List<SupporterDeviceSubscription> linked = new ArrayList<>();
			for (SupporterDeviceSubscription s : subscriptionList) {
				if (s.userId == null) {
					s.userId = pu.id;
					subscriptionsRepo.saveAndFlush(s);
					linked.add(s);
				}
			}
			sendPurchaseLinkedEmailAfterCommit(pu.id, List.of(), linked);
			return true;
		}
		return false;
	}

	public boolean updateInAppPurchaseUserId(CloudUsersRepository.CloudUser pu) {
		if (pu.orderid == null) {
			return false;
		}
		List<SupporterDeviceInAppPurchase> inAppPurchases = inAppPurchasesRepo.findByOrderId(pu.orderid);
		Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
		if (inAppPurchases != null && !inAppPurchases.isEmpty()) {
			List<SupporterDeviceInAppPurchase> linked = new ArrayList<>();
			for (SupporterDeviceInAppPurchase s : inAppPurchases) {
				if (s.userId == null && isProInappValid(s, inappMap) == null) {
					s.userId = pu.id;
					inAppPurchasesRepo.saveAndFlush(s);
					linked.add(s);
				}
			}
			sendPurchaseLinkedEmailAfterCommit(pu.id, linked, List.of());
			return true;
		}
		return false;
	}

	@Transactional
	public void relinkPurchasesToNewAccount(CloudUsersRepository.CloudUser previousUser, int newUserId) {
		List<SupporterDeviceSubscription> subscriptionList = subscriptionsRepo.findAllByUserId(previousUser.id);
		for (SupporterDeviceSubscription s : subscriptionList) {
			s.userId = newUserId;
			subscriptionsRepo.saveAndFlush(s);
		}
		if (!subscriptionList.isEmpty()) {
			LOG.info("Relinked " + subscriptionList.size() + " subscriptions from user " + previousUser.id + " to userId " + newUserId);
		}
		List<SupporterDeviceInAppPurchase> iapList = inAppPurchasesRepo.findByUserId(previousUser.id);
		for (SupporterDeviceInAppPurchase iap : iapList) {
			iap.userId = newUserId;
			inAppPurchasesRepo.saveAndFlush(iap);
		}
		if (!iapList.isEmpty()) {
			LOG.info("Relinked " + iapList.size() + " in-app purchases from user " + previousUser.id + " to userId " + newUserId);
		}

		previousUser.orderid = null;
		usersRepository.saveAndFlush(previousUser);
		LOG.info("Cleared orderId for previous user " + previousUser.id);

		sendPurchaseLinkedEmailAfterCommit(newUserId, iapList, subscriptionList);
	}

	private void sendPurchaseLinkedEmailAfterCommit(int newUserId, List<SupporterDeviceInAppPurchase> purchases,
	                                                List<SupporterDeviceSubscription> subscriptions) {
		SupporterDeviceSubscription sub = subscriptions.stream()
				.filter(s -> !Boolean.FALSE.equals(s.valid)).findFirst().orElse(null);
		SupporterDeviceInAppPurchase iap = purchases.stream()
				.filter(p -> !Boolean.FALSE.equals(p.valid)).findFirst().orElse(null);
		boolean subscription = sub != null;
		String productName;
		if (subscription) {
			productName = purchasesDataLoader.subscriptionName(sub.sku);
		} else if (iap != null) {
			productName = purchasesDataLoader.inAppName(iap.sku);
		} else {
			return;
		}
		CloudUsersRepository.CloudUser newUser = usersRepository.findById(newUserId);
		if (newUser == null || newUser.email == null) {
			return;
		}
		emailSender.sendAfterCommit(() -> {
			try {
				emailSender.sendPurchaseLinkedEmail(newUser.email, emailSender.getLatestUserLang(newUserId), productName,
						subscription);
			} catch (Exception e) {
				LOG.error("Failed to send purchase linked email: " + e.getMessage(), e);
			}
		});
	}

	@NotNull
	public Map<String, String> getSubscriptionInfo(DeviceSubscriptionsRepository.SupporterDeviceSubscription sub) {
		Map<String, String> subMap = new HashMap<>();
		subMap.put("sku", sub.sku);
		subMap.put(PLATFORM_KEY, PurchaseHelper.getPlatformBySku(sub.sku));
		if (sub.valid != null) {
			subMap.put(VALID_KEY, sub.valid.toString());
		}
		String state = "undefined";
		if (sub.starttime != null) {
			subMap.put(START_TIME_KEY, String.valueOf(sub.starttime.getTime()));
		}
		if (sub.expiretime != null) {
			long expireTimeMs = sub.expiretime.getTime();
			int paymentState = sub.paymentstate == null ? 1 : sub.paymentstate;
			boolean autoRenewing = sub.autorenewing != null && sub.autorenewing;
			if (expireTimeMs > System.currentTimeMillis()) {
				if (paymentState == 1 && autoRenewing) {
					state = "active";
				} else if (paymentState == 1) {
					state = "cancelled";
				} else if (paymentState == 0 && autoRenewing) {
					state = "in_grace_period";
				}
			} else {
				if (paymentState == 0 && autoRenewing) {
					state = "on_hold";
				} else if (paymentState == 1 && autoRenewing) {
					state = "paused";
				} else if (paymentState == 1) {
					state = "expired";
				}
			}
			subMap.put(EXPIRE_TIME_KEY, String.valueOf(expireTimeMs));
		}
		subMap.put(STATE_KEY, state);
		Map<String, PurchasesDataLoader.Subscription> subBaseMap = purchasesDataLoader.getSubscriptions();
		PurchasesDataLoader.Subscription subBaseData = subBaseMap.get(sub.sku);
		if (subBaseData != null) {
			ObjectMapper objectMapper = new ObjectMapper();
			@SuppressWarnings("unchecked")
			Map<String, Object> subBaseDataMap = objectMapper.convertValue(subBaseData, Map.class);
			for (Entry<String, Object> entry : subBaseDataMap.entrySet()) {
				String name = entry.getKey();
				Object object = entry.getValue();
				if (object != null && !subMap.containsKey(name)) {
					subMap.put(name, object.toString());
				}
			}
		}
		return subMap;
	}

	public String getSubscriptionName(DeviceSubscriptionsRepository.SupporterDeviceSubscription s) {
		String sku = s.sku;
		if (sku == null) {
			return null;
		}

		if (sku.contains("_live_")) {
			return "OsmAnd Live";
		}
		if (sku.contains("promo")) {
			return "OsmAnd Promo";
		}
		if (sku.contains("maps")) {
			return "OsmAnd+";
		}

		return "Other";

	}

	public String getSubscriptionType(DeviceSubscriptionsRepository.SupporterDeviceSubscription s) {
		String sku = s.sku;
		if (sku == null) {
			return null;
		}
		if (sku.contains(".annual")) {
			return "annual";
		} else if (sku.contains(".monthly")) {
			return "monthly";
		}
		return null;
	}

	public String getSubscriptionBillingDate(DeviceSubscriptionsRepository.SupporterDeviceSubscription s) {
		if (Boolean.TRUE.equals(s.autorenewing) && s.expiretime != null) {
			return String.valueOf(s.expiretime.getTime());
		}
		return null;
	}

	@NotNull
	public Map<String, String> getInAppInfo(DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase inAppPurchase) {
		Map<String, String> inAppMap = new HashMap<>();
		inAppMap.put("sku", inAppPurchase.sku);
		if (inAppPurchase.valid != null) {
			inAppMap.put(VALID_KEY, inAppPurchase.valid.toString());
		}
		if (inAppPurchase.purchaseTime != null) {
			inAppMap.put(PURCHASE_TIME_KEY, String.valueOf(inAppPurchase.purchaseTime.getTime()));
		}
		return inAppMap;
	}

	public String getInAppName(DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase inAppPurchase) {
		String sku = inAppPurchase.sku;
		if (sku == null) {
			return null;
		}
		if (sku.contains("maps")) {
			return "Maps+";
		}
		if (sku.contains("osmand_premium")) {
			return "OsmAnd Premium";
		}
		return "Other";
	}

	public String getInAppStore(DeviceInAppPurchasesRepository.SupporterDeviceInAppPurchase inAppPurchase) {
		String platform = PurchaseHelper.getPlatformBySku(inAppPurchase.sku);
		if (platform == null) {
			return null;
		}
		return parsePlatform(platform);
	}

	private String parsePlatform(String platform) {
		if (platform == null) {
			return "Other";
		}
		return switch (platform) {
			case PLATFORM_GOOGLE -> PLATFORM_WEB_NAME_GOOGLE;
			case PLATFORM_APPLE -> PLATFORM_WEB_NAME_APPLE;
			case PLATFORM_HUAWEI -> PLATFORM_WEB_NAME_HUAWEI;
			case PLATFORM_AMAZON -> PLATFORM_WEB_NAME_AMAZON;
			case PLATFORM_FASTSPRING -> PLATFORM_WEB_NAME_FASTSPRING;
			default -> "Other";
		};
	}

	public Map<String, String> getUserAccountInfo(CloudUsersRepository.CloudUser pu, String errorMsgOrderId) {
		Map<String, PurchasesDataLoader.Subscription> subMap = purchasesDataLoader.getSubscriptions();
		Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
		Map<String, String> info = new HashMap<>();
		String orderId = pu.orderid;
		if (orderId == null || errorMsgOrderId != null) {
			info.put(ACCOUNT_KEY, FREE_ACCOUNT);
			info.put(MAX_ACCOUNT_SIZE, String.valueOf((MAXIMUM_FREE_ACCOUNT_SIZE)));
		} else {
			info.put(MAX_ACCOUNT_SIZE, String.valueOf((MAXIMUM_ACCOUNT_SIZE)));
			List<DeviceSubscriptionsRepository.SupporterDeviceSubscription> subscriptions = subscriptionsRepo.findByOrderId(orderId);
			if (!subscriptions.isEmpty()) {
				// get main pro subscription
				DeviceSubscriptionsRepository.SupporterDeviceSubscription subscription = subscriptions.get(0);
				if (subscriptions.size() > 1) {
					subscription = subscriptions.stream()
							.filter(s -> Boolean.TRUE.equals(s.valid))
							.findFirst()
							.orElse(subscription);
				}

				Map<String, String> subInfo = getSubscriptionInfo(subscription);
				info.putAll(subInfo);

				PurchasesDataLoader.Subscription subBaseData = subMap.get(subscription.sku);
				if (subBaseData == null) {
					LOG.info("No subscription data found for sku: " + subscription.sku);
					info.put(PURCHASE_NAME_KEY, getSubscriptionName(subscription));
				} else {
					info.put(PURCHASE_NAME_KEY, subBaseData.name());
				}
			} else {
				inAppPurchasesRepo.findByOrderId(orderId).stream().findFirst().ifPresent(p -> {
					PurchasesDataLoader.InApp inAppBaseData = inappMap.get(p.sku);
					info.put(PURCHASE_NAME_KEY, inAppBaseData != null ? inAppBaseData.name() : getInAppName(p));
				});
			}
		}
		List<SupporterDeviceSubscription> userSubscriptions = subscriptionsRepo.findAllByUserId(pu.id);
		List<SupporterDeviceInAppPurchase> userInApps = inAppPurchasesRepo.findByUserId(pu.id);
		if (hasValidMapsPurchase(userSubscriptions, userInApps, subMap, inappMap)) {
			info.put(MAPS_PLUS_KEY, "true");
		}
		// get other purchases
		info.put(SUBSCRIPTIONS_KEY, gson.toJson(getAllSubscriptionsInfo(userSubscriptions, subMap)));
		info.put(IN_APP_PURCHASES_KEY, gson.toJson(getAllInAppsInfo(userInApps, inappMap)));

		return info;
	}

	private List<Map<String, String>> getAllSubscriptionsInfo(List<SupporterDeviceSubscription> subscriptionList,
	                                                         Map<String, PurchasesDataLoader.Subscription> subMap) {
		List<Map<String, String>> subsInfo = new ArrayList<>();
		if (subscriptionList != null && !subscriptionList.isEmpty()) {
			subscriptionList.sort((a, b) -> {
				if (a.starttime == null && b.starttime == null) return 0;
				if (a.starttime == null) return 1;
				if (b.starttime == null) return -1;
				return b.starttime.compareTo(a.starttime);
			});
			subscriptionList.forEach(s -> {
				PurchasesDataLoader.Subscription subBaseData = subMap.get(s.sku);
				if (subBaseData != null && !subBaseData.isCrossPlatform()) {
					return; // skip non-cross-platform subscriptions
				}
				Map<String, String> subInfo = getSubscriptionInfo(s);
				if (subBaseData == null) {
					LOG.info("No subscription data found for sku: " + s.sku);
					subInfo.put(PURCHASE_NAME_KEY, getSubscriptionName(s));
					subInfo.put(PURCHASE_TYPE_KEY, getSubscriptionType(s));
				} else {
					subInfo.put(PURCHASE_NAME_KEY, subBaseData.name());
					subInfo.put(PURCHASE_TYPE_KEY, getPurchaseType(s.sku));
				}
				subInfo.put(PURCHASE_STORE_KEY, parsePlatform(PurchaseHelper.getPlatformBySku(s.sku)));
				subInfo.put(BILLING_DATE_KEY, getSubscriptionBillingDate(s));
				subsInfo.add(subInfo);
			});
		}
		return subsInfo;
	}

	public String getPurchaseType(String sku) {
		PurchasesDataLoader.Subscription subscription = purchasesDataLoader.getSubscriptions().get(sku);
		if (subscription != null) {
			PurchasesDataLoader.Plan plan = subscription.plan();
			return plan != null && plan.isAnnual() ? "annual" : "monthly";
		}

		return purchasesDataLoader.getInApps().containsKey(sku) ? PURCHASE_TYPE_ONE_TIME : null;
	}

	public FastSpringHelper.FastSpringProduct findFastSpringProduct(String id, String type, boolean test) {
		for (FastSpringHelper.FastSpringProduct p : FastSpringHelper.products) {
			if (p.id().equals(id) && p.isTest() == test && type.equals(getPurchaseType(p.sku()))) {
				return p;
			}
		}

		return null;
	}

	public boolean hasIdenticalActivePurchase(CloudUsersRepository.CloudUser pu, String sku) {
		String type = getPurchaseType(sku);
		if (type == null) {
			return false;
		}
		Map<String, PurchasesDataLoader.Subscription> subMap = purchasesDataLoader.getSubscriptions();
		Map<String, PurchasesDataLoader.InApp> inappMap = purchasesDataLoader.getInApps();
		String name = subMap.containsKey(sku) ? subMap.get(sku).name() : inappMap.get(sku).name();
		if (PURCHASE_TYPE_ONE_TIME.equals(type)) {
			return inAppPurchasesRepo.findByUserId(pu.id).stream()
					.anyMatch(p -> Boolean.TRUE.equals(p.valid)
							&& inappMap.containsKey(p.sku)
							&& name.equals(inappMap.get(p.sku).name()));
		}

		return subscriptionsRepo.findAllByUserId(pu.id).stream()
				.anyMatch(s -> PLATFORM_FASTSPRING.equals(PurchaseHelper.getPlatformBySku(s.sku))
						&& Boolean.TRUE.equals(s.valid)
						&& Boolean.TRUE.equals(s.autorenewing)
						&& subMap.containsKey(s.sku)
						&& name.equals(subMap.get(s.sku).name())
						&& type.equals(getPurchaseType(s.sku)));
	}

	private List<Map<String, String>> getAllInAppsInfo(List<SupporterDeviceInAppPurchase> purchases,
	                                                  Map<String, PurchasesDataLoader.InApp> inappMap) {
		List<Map<String, String>> inAppPurchasesInfo = new ArrayList<>();
		if (purchases != null && !purchases.isEmpty()) {
			purchases.sort((a, b) -> {
				if (a.purchaseTime == null && b.purchaseTime == null) return 0;
				if (a.purchaseTime == null) return 1;
				if (b.purchaseTime == null) return -1;
				return b.purchaseTime.compareTo(a.purchaseTime);
			});
			purchases.forEach(p -> {
				PurchasesDataLoader.InApp inAppBaseData = inappMap.get(p.sku);
				if (inAppBaseData != null && !inAppBaseData.isCrossPlatform()) {
					return; // skip non-cross-platform in-app purchases
				}
				Map<String, String> pInfo = getInAppInfo(p);
				if (inAppBaseData == null) {
					LOG.info("No in-app purchase data found for sku: " + p.sku);
					pInfo.put(PURCHASE_NAME_KEY, getInAppName(p));
				} else {
					pInfo.put(PURCHASE_NAME_KEY, inAppBaseData.name());
				}
				pInfo.put(PURCHASE_STORE_KEY, getInAppStore(p));
				pInfo.put(PLATFORM_KEY, PurchaseHelper.getPlatformBySku(p.sku));
				inAppPurchasesInfo.add(pInfo);
			});
		}
		return inAppPurchasesInfo;
	}

	public ResponseEntity<String> error(String txt) {
		// clients don't accept error requests (neither mobile, neither http)
		return ResponseEntity.badRequest().body(String.format("{\"error\": \"%s.\"}", txt.replace('"', '\'')));
	}

}
