package net.osmand.purchases;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.io.InputStream;

import org.junit.Test;

import com.google.api.client.json.jackson2.JacksonFactory;
import com.google.api.services.androidpublisher.model.Money;
import com.google.api.services.androidpublisher.model.SubscriptionOffer;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseLineItem;
import com.google.api.services.androidpublisher.model.SubscriptionPurchaseV2;

import net.osmand.purchases.SubscriptionPurchase.IntroductoryPriceInfo;

// Google Play API v2 responses: src/test/resources/google/*.json, all ids and tokens are invented
public class GoogleIAPHelperTest {

	private static <T> T read(String name, Class<T> type) throws IOException {
		try (InputStream in = GoogleIAPHelperTest.class.getResourceAsStream("/google/" + name)) {
			return JacksonFactory.getDefaultInstance().fromInputStream(in, type);
		}
	}

	private static SubscriptionPurchase map(String name, String sku) throws IOException {
		SubscriptionPurchaseV2 subscription = read(name, SubscriptionPurchaseV2.class);
		return GoogleIAPHelper.toSubscriptionPurchase(subscription, GoogleIAPHelper.getLineItem(subscription, sku), null, null);
	}

	private static Money money(String currency, long units, int nanos) {
		return new Money().setCurrencyCode(currency).setUnits(units).setNanos(nanos);
	}

	@Test
	public void active() throws IOException {
		SubscriptionPurchase p = map("active.json", "osmand_pro_monthly_free_v1");
		assertEquals("GPA.0000-0000-0000-00001..1", p.getOrderId());
		assertEquals(Long.valueOf(1796119205123L), p.getStartTimeMillis());
		assertEquals(Long.valueOf(1798797600456L), p.getExpiryTimeMillis());
		assertTrue(p.getAutoRenewing());
		assertEquals(Integer.valueOf(1), p.getPaymentState());
		assertEquals(Long.valueOf(24990000L), p.getPriceAmountMicros());
		assertEquals("SAR", p.getPriceCurrencyCode());
		assertNull(p.getIntroductoryPriceInfo());
	}

	@Test
	public void gracePeriodIsPaymentPending() throws IOException {
		SubscriptionPurchase p = map("grace-period.json", "osmand_pro_monthly_free_v1");
		assertEquals(Integer.valueOf(0), p.getPaymentState());
		assertTrue(p.getAutoRenewing());
		assertEquals(Long.valueOf(1797755400000L), p.getExpiryTimeMillis());
	}

	@Test
	public void onHoldIsPaymentPending() throws IOException {
		assertEquals(Integer.valueOf(0), map("on-hold.json", "osmand_pro_monthly_free_v1").getPaymentState());
	}

	@Test
	public void canceledStillRunningIsPaymentReceived() throws IOException {
		SubscriptionPurchase p = map("canceled.json", "osmand_maps_annual_free_v1");
		assertEquals(Integer.valueOf(1), p.getPaymentState());
		assertFalse("autoRenewEnabled is left out of a canceled subscription", p.getAutoRenewing());
		assertEquals(Long.valueOf(14990000L), p.getPriceAmountMicros());
	}

	@Test
	public void expiredHasNoPaymentState() throws IOException {
		SubscriptionPurchase p = map("expired.json", "osmand_pro_annual_free_v1");
		assertNull(p.getPaymentState());
		assertFalse(p.getAutoRenewing());
		assertEquals(Long.valueOf(1795350027215L), p.getStartTimeMillis());
		assertEquals(Long.valueOf(1795351027809L), p.getExpiryTimeMillis());
		assertEquals("a price without nanos", Long.valueOf(119000000L), p.getPriceAmountMicros());
		assertEquals("ILS", p.getPriceCurrencyCode());
	}

	@Test
	public void expiredTestPurchase() throws IOException {
		SubscriptionPurchase p = map("expired-test-purchase.json", "osmand_pro_annual_free_v1");
		assertNull(p.getPaymentState());
		assertEquals(Long.valueOf(1299990000L), p.getPriceAmountMicros());
	}

	@Test
	public void priceChangeUsesRecurringPrice() throws IOException {
		SubscriptionPurchase p = map("legacy-price-change.json", "osm_live_subscription_annual_full_v2");
		assertEquals(Integer.valueOf(1), p.getPaymentState());
		assertEquals(Long.valueOf(24990000L), p.getPriceAmountMicros());
		assertEquals("BRL", p.getPriceCurrencyCode());
	}

	@Test
	public void lineItemIsFoundBySku() throws IOException {
		SubscriptionPurchaseV2 subscription = read("active.json", SubscriptionPurchaseV2.class);
		assertNotNull(GoogleIAPHelper.getLineItem(subscription, "osmand_pro_monthly_free_v1"));
		assertNull(GoogleIAPHelper.getLineItem(subscription, "osmand_pro_annual_free_v1"));
	}

	@Test
	public void introPriceFromRelativeDiscount() throws IOException {
		SubscriptionOffer offer = read("offer-introprice.json", SubscriptionOffer.class);
		SubscriptionPurchaseV2 subscription = read("intro-price.json", SubscriptionPurchaseV2.class);
		SubscriptionPurchaseLineItem item = GoogleIAPHelper.getLineItem(subscription, "osmand_maps_annual_free_v1");
		IntroductoryPriceInfo fr = GoogleIAPHelper.toSubscriptionPurchase(subscription, item, offer, "P1Y").getIntroductoryPriceInfo();
		assertEquals("14.99 with 50% off, rounded half up", Long.valueOf(7500000L), fr.getIntroductoryPriceAmountMicros());
		assertEquals("EUR", fr.getIntroductoryPriceCurrencyCode());
		assertEquals(Integer.valueOf(1), fr.getIntroductoryPriceCycles());
		assertEquals("P12M", fr.getIntroductoryPricePeriod());
		IntroductoryPriceInfo it = GoogleIAPHelper.getIntroductoryPriceInfo(offer, "IT", money("EUR", 9, 990000000), "P1Y");
		assertEquals("9.99 with 50% off, rounded half up", Long.valueOf(5000000L), it.getIntroductoryPriceAmountMicros());
	}

	@Test
	public void introPriceIsRoundedToCurrencyDigits() throws IOException {
		SubscriptionOffer offer = read("offer-introprice.json", SubscriptionOffer.class);
		IntroductoryPriceInfo info = GoogleIAPHelper.getIntroductoryPriceInfo(offer, "FR", money("JPY", 1499, 0), "P1Y");
		assertEquals("yen has no fraction digits", Long.valueOf(750000000L), info.getIntroductoryPriceAmountMicros());
	}

	@Test
	public void unknownCurrencyHasTwoFractionDigits() throws IOException {
		SubscriptionOffer offer = read("offer-introprice.json", SubscriptionOffer.class);
		IntroductoryPriceInfo info = GoogleIAPHelper.getIntroductoryPriceInfo(offer, "FR", money("XYZ", 9, 990000000), "P1Y");
		assertEquals(Long.valueOf(5000000L), info.getIntroductoryPriceAmountMicros());
	}

	@Test
	public void regionWithoutConfigHasNoIntroPrice() throws IOException {
		SubscriptionOffer offer = read("offer-introprice.json", SubscriptionOffer.class);
		assertNull(GoogleIAPHelper.getIntroductoryPriceInfo(offer, "US", money("USD", 5, 990000000), "P1Y"));
	}

	// offers below are built from the API schema, OsmAnd offers use relativeDiscount only
	private static SubscriptionOffer offer(String phases) throws IOException {
		return JacksonFactory.getDefaultInstance().fromString("{\"offerId\":\"test\",\"phases\":[" + phases + "]}", SubscriptionOffer.class);
	}

	@Test
	public void introPriceFromPhasePrice() throws IOException {
		SubscriptionOffer offer = offer("{\"duration\":\"P1M\",\"recurrenceCount\":3,\"regionalConfigs\":[{\"regionCode\":\"DE\","
				+ "\"price\":{\"currencyCode\":\"EUR\",\"units\":\"1\",\"nanos\":990000000}}]}");
		IntroductoryPriceInfo info = GoogleIAPHelper.getIntroductoryPriceInfo(offer, "DE", money("EUR", 5, 990000000), "P1Y");
		assertEquals(Long.valueOf(1990000L), info.getIntroductoryPriceAmountMicros());
		assertEquals(Integer.valueOf(3), info.getIntroductoryPriceCycles());
		assertEquals("P1M", info.getIntroductoryPricePeriod());
	}

	@Test
	public void introPriceFromAbsoluteDiscount() throws IOException {
		SubscriptionOffer offer = offer("{\"duration\":\"P1Y\",\"recurrenceCount\":1,\"regionalConfigs\":[{\"regionCode\":\"DE\","
				+ "\"absoluteDiscount\":{\"currencyCode\":\"EUR\",\"units\":\"2\"}}]}");
		IntroductoryPriceInfo info = GoogleIAPHelper.getIntroductoryPriceInfo(offer, "DE", money("EUR", 9, 990000000), "P1Y");
		assertEquals(Long.valueOf(7990000L), info.getIntroductoryPriceAmountMicros());
	}

	@Test
	public void freePhaseIsNotIntroPrice() throws IOException {
		String free = "{\"duration\":\"P7D\",\"recurrenceCount\":1,\"regionalConfigs\":[{\"regionCode\":\"DE\",\"free\":{}}]}";
		String discount = "{\"duration\":\"P1Y\",\"recurrenceCount\":1,\"regionalConfigs\":[{\"regionCode\":\"DE\",\"relativeDiscount\":0.5}]}";
		assertNull(GoogleIAPHelper.getIntroductoryPriceInfo(offer(free), "DE", money("EUR", 9, 990000000), "P1Y"));
		IntroductoryPriceInfo info = GoogleIAPHelper.getIntroductoryPriceInfo(offer(free + "," + discount), "DE", money("EUR", 9, 990000000), "P1Y");
		assertEquals("P1Y", info.getIntroductoryPricePeriod());
		assertEquals(Long.valueOf(5000000L), info.getIntroductoryPriceAmountMicros());
	}

	// $12 a year with a 3-month phase, as in the Google offer reference
	@Test
	public void discountIsProratedOverPhase() throws IOException {
		String quarter = "{\"duration\":\"P3M\",\"recurrenceCount\":1,\"regionalConfigs\":[{\"regionCode\":\"US\",";
		SubscriptionOffer relative = offer(quarter + "\"relativeDiscount\":0.5}]}");
		SubscriptionOffer absolute = offer(quarter + "\"absoluteDiscount\":{\"currencyCode\":\"USD\",\"units\":\"1\"}}]}");
		assertEquals(Long.valueOf(1500000L), GoogleIAPHelper.getIntroductoryPriceInfo(relative, "US", money("USD", 12, 0), "P1Y")
				.getIntroductoryPriceAmountMicros());
		assertEquals(Long.valueOf(2000000L), GoogleIAPHelper.getIntroductoryPriceInfo(absolute, "US", money("USD", 12, 0), "P1Y")
				.getIntroductoryPriceAmountMicros());
	}

	@Test
	public void unknownProrationHasNoIntroPrice() throws IOException {
		SubscriptionOffer weeks = offer("{\"duration\":\"P1W\",\"recurrenceCount\":4,\"regionalConfigs\":[{\"regionCode\":\"US\",\"relativeDiscount\":0.5}]}");
		assertNull(GoogleIAPHelper.getIntroductoryPriceInfo(weeks, "US", money("USD", 5, 990000000), "P1M"));
		assertNull("the base plan is not loaded", GoogleIAPHelper.getIntroductoryPriceInfo(weeks, "US", money("USD", 5, 990000000), null));
	}

	// no such OsmAnd subscriptions: the free trial follows the Google example, the others the API schema
	@Test
	public void freeTrial() throws IOException {
		SubscriptionPurchase p = map("free-trial.json", "osmand_pro_monthly_free_v1");
		assertEquals(Integer.valueOf(2), p.getPaymentState());
		assertNull("no order id until the first payment", p.getOrderId());
	}

	@Test
	public void deferredPlanChange() throws IOException {
		assertEquals(Integer.valueOf(3), map("deferred-plan-change.json", "osmand_pro_annual_full_v1").getPaymentState());
	}

	@Test
	public void paused() throws IOException {
		SubscriptionPurchase p = map("paused.json", "osmand_pro_monthly_free_v1");
		assertEquals(Integer.valueOf(1), p.getPaymentState());
		assertTrue(p.getAutoRenewing());
	}

	@Test
	public void prepaid() throws IOException {
		SubscriptionPurchase p = map("prepaid.json", "osmand_pro_annual_free_v1");
		assertNull(p.getPriceAmountMicros());
		assertNull(p.getPriceCurrencyCode());
		assertFalse(p.getAutoRenewing());
		assertNull(p.getIntroductoryPriceInfo());
		assertEquals(Integer.valueOf(1), p.getPaymentState());
		assertEquals(Long.valueOf(1827655200000L), p.getExpiryTimeMillis());
	}
}
