package net.osmand.purchases;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Period;
import java.util.Currency;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import org.apache.commons.logging.Log;

import com.google.api.client.util.DateTime;
import com.google.api.services.androidpublisher.AndroidPublisher;
import com.google.api.services.androidpublisher.model.AutoRenewingPlan;
import com.google.api.services.androidpublisher.model.BasePlan;
import com.google.api.services.androidpublisher.model.DeferSubscriptionPurchaseRequest;
import com.google.api.services.androidpublisher.model.DeferSubscriptionPurchaseResponse;
import com.google.api.services.androidpublisher.model.DeferralContext;
import com.google.api.services.androidpublisher.model.ItemExpiryTimeDetails;
import com.google.api.services.androidpublisher.model.Money;
import com.google.api.services.androidpublisher.model.OfferDetails;
import com.google.api.services.androidpublisher.model.RegionalSubscriptionOfferPhaseConfig;
import com.google.api.services.androidpublisher.model.Subscription;
import com.google.api.services.androidpublisher.model.SubscriptionOffer;
import com.google.api.services.androidpublisher.model.SubscriptionOfferPhase;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseLineItem;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseV2;

import net.osmand.PlatformUtil;
import net.osmand.purchases.SubscriptionPurchase.IntroductoryPriceInfo;
import net.osmand.util.Algorithms;

public class GoogleIAPHelper {

	private static final Log LOGGER = PlatformUtil.getLog(GoogleIAPHelper.class);

	private final AndroidPublisher publisher;
	private final Map<String, SubscriptionOffer> offers = new HashMap<>();
	private final Map<String, Subscription> products = new HashMap<>();

	public GoogleIAPHelper(AndroidPublisher publisher) {
		this.publisher = publisher;
	}

	public SubscriptionPurchaseV2 getSubscription(String sku, String purchaseToken) throws IOException {
		return publisher.purchases().subscriptionsv2().get(getPackageName(sku), purchaseToken).execute();
	}

	@Nullable
	public Long extendSubscription(String sku, String purchaseToken, String etag, int days, boolean validateOnly) throws IOException {
		DeferralContext context = new DeferralContext()
				.setEtag(etag)
				.setDeferDuration(TimeUnit.DAYS.toSeconds(days) + "s")
				.setValidateOnly(validateOnly);
		DeferSubscriptionPurchaseRequest request = new DeferSubscriptionPurchaseRequest().setDeferralContext(context);
		DeferSubscriptionPurchaseResponse response = publisher.purchases().subscriptionsv2()
				.defer(getPackageName(sku), purchaseToken, request).execute();
		if (response != null && response.getItemExpiryTimeDetails() != null) {
			for (ItemExpiryTimeDetails item : response.getItemExpiryTimeDetails()) {
				if (sku.equals(item.getProductId())) {
					return parseTime(item.getExpiryTime());
				}
			}
		}

		return null;
	}

	@Nullable
	public SubscriptionPurchase getSubscriptionPurchase(SubscriptionPurchaseV2 subscription, String sku) {
		SubscriptionPurchaseLineItem item = getLineItem(subscription, sku);
		if (item == null) {
			return null;
		}
		SubscriptionOffer offer = getOffer(sku, item);
		return toSubscriptionPurchase(subscription, item, offer, offer != null ? getBillingPeriod(sku, offer.getBasePlanId()) : null);
	}

	@Nullable
	public static Long getExpiryTime(SubscriptionPurchaseV2 subscription, String sku) {
		SubscriptionPurchaseLineItem item = getLineItem(subscription, sku);
		return item != null ? parseTime(item.getExpiryTime()) : null;
	}

	@Nullable
	public static String getOrderId(SubscriptionPurchaseV2 subscription, String sku) {
		SubscriptionPurchaseLineItem item = getLineItem(subscription, sku);

		return item != null ? item.getLatestSuccessfulOrderId() : null;
	}

	// API v1 fields from API v2: https://developer.android.com/google/play/billing/play-developer-apis-deprecations
	static SubscriptionPurchase toSubscriptionPurchase(SubscriptionPurchaseV2 subscription, SubscriptionPurchaseLineItem item,
	                                                   SubscriptionOffer offer, String billingPeriod) {
		AutoRenewingPlan plan = item.getAutoRenewingPlan();
		Money price = plan != null ? plan.getRecurringPrice() : null;
		return new SubscriptionPurchase()
				.setOrderId(item.getLatestSuccessfulOrderId())
				.setStartTimeMillis(parseTime(subscription.getStartTime()))
				.setExpiryTimeMillis(parseTime(item.getExpiryTime()))
				.setAutoRenewing(plan != null && Boolean.TRUE.equals(plan.getAutoRenewEnabled()))
				.setPaymentState(getPaymentState(subscription.getSubscriptionState(), item))
				.setPriceAmountMicros(price != null ? toMicros(price) : null)
				.setPriceCurrencyCode(price != null ? price.getCurrencyCode() : null)
				.setIntroductoryPriceInfo(getIntroductoryPriceInfo(offer, subscription.getRegionCode(), price, billingPeriod));
	}

	@Nullable
	static SubscriptionPurchaseLineItem getLineItem(SubscriptionPurchaseV2 subscription, String sku) {
		if (subscription.getLineItems() != null) {
			for (SubscriptionPurchaseLineItem item : subscription.getLineItems()) {
				if (sku.equals(item.getProductId())) {
					return item;
				}
			}
		}
		return null;
	}

	// the intro price is the first paid phase of the offer: its own price or the base price prorated over the phase with the discount
	@Nullable
	static IntroductoryPriceInfo getIntroductoryPriceInfo(SubscriptionOffer offer, String regionCode, Money basePrice, String billingPeriod) {
		if (offer == null || offer.getPhases() == null || basePrice == null) {
			return null;
		}
		for (SubscriptionOfferPhase phase : offer.getPhases()) {
			RegionalSubscriptionOfferPhaseConfig config = getRegionalConfig(phase, regionCode);
			if (config == null || config.getFree() != null) {
				continue;
			}
			BigDecimal price;
			String currency = basePrice.getCurrencyCode();
			if (config.getPrice() != null) {
				price = toDecimal(config.getPrice());
				currency = config.getPrice().getCurrencyCode();
			} else if (config.getRelativeDiscount() != null || config.getAbsoluteDiscount() != null) {
				BigDecimal proratedPrice = prorate(toDecimal(basePrice), phase.getDuration(), billingPeriod);
				if (proratedPrice == null) {
					return null;
				}
				price = config.getRelativeDiscount() != null
						? proratedPrice.multiply(BigDecimal.ONE.subtract(BigDecimal.valueOf(config.getRelativeDiscount())))
						: proratedPrice.subtract(toDecimal(config.getAbsoluteDiscount()));
			} else {
				return null;
			}
			return new IntroductoryPriceInfo()
					.setIntroductoryPriceAmountMicros(price.setScale(getFractionDigits(currency), RoundingMode.HALF_UP).movePointRight(6).longValue())
					.setIntroductoryPriceCurrencyCode(currency)
					.setIntroductoryPriceCycles(phase.getRecurrenceCount())
					.setIntroductoryPricePeriod(phase.getDuration());
		}
		return null;
	}

	@Nullable
	private SubscriptionOffer getOffer(String sku, SubscriptionPurchaseLineItem item) {
		OfferDetails details = item.getOfferDetails();
		if (details == null || details.getOfferId() == null) {
			return null;
		}
		String key = sku + "/" + details.getBasePlanId() + "/" + details.getOfferId();
		if (!offers.containsKey(key)) {
			SubscriptionOffer offer = null;
			try {
				offer = publisher.monetization().subscriptions().basePlans().offers()
						.get(getPackageName(sku), sku, details.getBasePlanId(), details.getOfferId()).execute();
			} catch (IOException e) {
				LOGGER.error(String.format("Error retrieving Google offer %s: %s", key, e.getMessage()), e);
			}
			offers.put(key, offer);
		}
		return offers.get(key);
	}

	@Nullable
	private String getBillingPeriod(String sku, String basePlanId) {
		if (!products.containsKey(sku)) {
			Subscription product = null;
			try {
				product = publisher.monetization().subscriptions().get(getPackageName(sku), sku).execute();
			} catch (IOException e) {
				LOGGER.error(String.format("Error retrieving Google subscription %s: %s", sku, e.getMessage()), e);
			}
			products.put(sku, product);
		}
		Subscription product = products.get(sku);
		if (product != null && product.getBasePlans() != null) {
			for (BasePlan plan : product.getBasePlans()) {
				if (Algorithms.objectEquals(plan.getBasePlanId(), basePlanId)) {
					if (plan.getAutoRenewingBasePlanType() != null) {
						return plan.getAutoRenewingBasePlanType().getBillingPeriodDuration();
					}
					if (plan.getInstallmentsBasePlanType() != null) {
						return plan.getInstallmentsBasePlanType().getBillingPeriodDuration();
					}
				}
			}
		}
		return null;
	}

	// API v1 paymentState: 0 payment pending, 1 payment received, 2 free trial, 3 deferred plan change
	@Nullable
	private static Integer getPaymentState(String state, SubscriptionPurchaseLineItem item) {
		switch (state == null ? "" : state) {
			case "SUBSCRIPTION_STATE_PENDING":
			case "SUBSCRIPTION_STATE_IN_GRACE_PERIOD":
			case "SUBSCRIPTION_STATE_ON_HOLD":
				return 0;
			case "SUBSCRIPTION_STATE_ACTIVE":
				if (item.getOfferPhase() != null && item.getOfferPhase().getFreeTrial() != null) {
					return 2;
				}
				return item.getDeferredItemReplacement() != null ? 3 : 1;
			// API v1 returned 1 for a canceled subscription that still runs
			case "SUBSCRIPTION_STATE_CANCELED":
			case "SUBSCRIPTION_STATE_PAUSED":
				return 1;
			default:
				return null;
		}
	}

	@Nullable
	private static RegionalSubscriptionOfferPhaseConfig getRegionalConfig(SubscriptionOfferPhase phase, String regionCode) {
		if (phase.getRegionalConfigs() != null) {
			for (RegionalSubscriptionOfferPhaseConfig config : phase.getRegionalConfigs()) {
				if (Algorithms.objectEquals(config.getRegionCode(), regionCode)) {
					return config;
				}
			}
		}
		return null;
	}

	private static String getPackageName(String sku) {
		return sku.startsWith("osm_free") || sku.contains("_free_") ? UpdateSubscription.GOOGLE_PACKAGE_NAME_FREE : UpdateSubscription.GOOGLE_PACKAGE_NAME;
	}

	@Nullable
	private static Long parseTime(String time) {
		return time == null ? null : DateTime.parseRfc3339(time).getValue();
	}

	private static int getFractionDigits(String currency) {
		try {
			return Math.max(Currency.getInstance(currency).getDefaultFractionDigits(), 0);
		} catch (IllegalArgumentException e) {
			return 2;
		}
	}

	// Google does not say how days and weeks are prorated against months and years
	@Nullable
	private static BigDecimal prorate(BigDecimal basePrice, String phaseDuration, String billingPeriod) {
		if (phaseDuration == null || billingPeriod == null) {
			return null;
		}
		Period phase = Period.parse(phaseDuration);
		Period billing = Period.parse(billingPeriod);
		long phaseUnits;
		long billingUnits;
		if (phase.getDays() == 0 && billing.getDays() == 0) {
			phaseUnits = phase.toTotalMonths();
			billingUnits = billing.toTotalMonths();
		} else if (phase.toTotalMonths() == 0 && billing.toTotalMonths() == 0) {
			phaseUnits = phase.getDays();
			billingUnits = billing.getDays();
		} else {
			return null;
		}
		return basePrice.multiply(BigDecimal.valueOf(phaseUnits)).divide(BigDecimal.valueOf(billingUnits), 10, RoundingMode.HALF_UP);
	}

	private static long toMicros(Money money) {
		long units = money.getUnits() == null ? 0 : money.getUnits();
		long nanos = money.getNanos() == null ? 0 : money.getNanos();
		return units * 1000000 + nanos / 1000;
	}

	private static BigDecimal toDecimal(Money money) {
		return BigDecimal.valueOf(toMicros(money), 6);
	}
}
