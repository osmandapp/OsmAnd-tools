package net.osmand.purchases;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Currency;
import java.util.HashMap;
import java.util.Map;

import javax.annotation.Nullable;

import org.apache.commons.logging.Log;

import com.google.api.client.util.DateTime;
import com.google.api.services.androidpublisher.AndroidPublisher;
import com.google.api.services.androidpublisher.model.AutoRenewingPlan;
import com.google.api.services.androidpublisher.model.IntroductoryPriceInfo;
import com.google.api.services.androidpublisher.model.Money;
import com.google.api.services.androidpublisher.model.OfferDetails;
import com.google.api.services.androidpublisher.model.RegionalSubscriptionOfferPhaseConfig;
import com.google.api.services.androidpublisher.model.SubscriptionOffer;
import com.google.api.services.androidpublisher.model.SubscriptionOfferPhase;
import com.google.api.services.androidpublisher.model.SubscriptionPurchase;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseLineItem;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseV2;

import net.osmand.PlatformUtil;
import net.osmand.util.Algorithms;

public class GoogleIAPHelper {

	private static final Log LOGGER = PlatformUtil.getLog(GoogleIAPHelper.class);

	private final AndroidPublisher publisher;
	private final Map<String, SubscriptionOffer> offers = new HashMap<>();

	public GoogleIAPHelper(AndroidPublisher publisher) {
		this.publisher = publisher;
	}

	public SubscriptionPurchaseV2 getSubscription(String sku, String purchaseToken) throws IOException {
		return publisher.purchases().subscriptionsv2().get(getPackageName(sku), purchaseToken).execute();
	}

	@Nullable
	public SubscriptionPurchase getSubscriptionPurchase(SubscriptionPurchaseV2 subscription, String sku) {
		SubscriptionPurchaseLineItem item = getLineItem(subscription, sku);
		return item != null ? toSubscriptionPurchase(subscription, item, getOffer(sku, item)) : null;
	}

	@Nullable
	public static Long getExpiryTime(SubscriptionPurchaseV2 subscription, String sku) {
		SubscriptionPurchaseLineItem item = getLineItem(subscription, sku);
		return item != null ? parseTime(item.getExpiryTime()) : null;
	}

	// API v1 fields from API v2: https://developer.android.com/google/play/billing/play-developer-apis-deprecations
	static SubscriptionPurchase toSubscriptionPurchase(SubscriptionPurchaseV2 subscription, SubscriptionPurchaseLineItem item,
	                                                   SubscriptionOffer offer) {
		AutoRenewingPlan plan = item.getAutoRenewingPlan();
		Money price = plan != null ? plan.getRecurringPrice() : null;
		return new SubscriptionPurchase()
				.setOrderId(item.getLatestSuccessfulOrderId())
				.setStartTimeMillis(parseTime(subscription.getStartTime()))
				.setExpiryTimeMillis(parseTime(item.getExpiryTime()))
				.setAutoRenewing(plan != null ? Boolean.TRUE.equals(plan.getAutoRenewEnabled()) : null)
				.setPaymentState(getPaymentState(subscription.getSubscriptionState(), item))
				.setPriceAmountMicros(price != null ? toMicros(price) : null)
				.setPriceCurrencyCode(price != null ? price.getCurrencyCode() : null)
				.setIntroductoryPriceInfo(getIntroductoryPriceInfo(offer, subscription.getRegionCode(), price));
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

	// the intro price is the first paid phase of the offer: its own price or the base price with the discount
	@Nullable
	static IntroductoryPriceInfo getIntroductoryPriceInfo(SubscriptionOffer offer, String regionCode, Money basePrice) {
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
			} else if (config.getRelativeDiscount() != null) {
				price = toDecimal(basePrice).multiply(BigDecimal.ONE.subtract(BigDecimal.valueOf(config.getRelativeDiscount())));
			} else if (config.getAbsoluteDiscount() != null) {
				price = toDecimal(basePrice).subtract(toDecimal(config.getAbsoluteDiscount()));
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

	private static long toMicros(Money money) {
		long units = money.getUnits() == null ? 0 : money.getUnits();
		long nanos = money.getNanos() == null ? 0 : money.getNanos();
		return units * 1000000 + nanos / 1000;
	}

	private static BigDecimal toDecimal(Money money) {
		return BigDecimal.valueOf(toMicros(money), 6);
	}
}
