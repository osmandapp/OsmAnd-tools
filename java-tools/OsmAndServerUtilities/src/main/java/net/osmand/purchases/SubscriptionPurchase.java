package net.osmand.purchases;

public class SubscriptionPurchase {

	private String orderId;
	private Long startTimeMillis;
	private Long expiryTimeMillis;
	private Boolean autoRenewing;
	private Integer paymentState;
	private Long priceAmountMicros;
	private String priceCurrencyCode;
	private String developerPayload;
	private IntroductoryPriceInfo introductoryPriceInfo;

	public String getOrderId() {
		return orderId;
	}

	public SubscriptionPurchase setOrderId(String orderId) {
		this.orderId = orderId;
		return this;
	}

	public Long getStartTimeMillis() {
		return startTimeMillis;
	}

	public SubscriptionPurchase setStartTimeMillis(Long startTimeMillis) {
		this.startTimeMillis = startTimeMillis;
		return this;
	}

	public Long getExpiryTimeMillis() {
		return expiryTimeMillis;
	}

	public SubscriptionPurchase setExpiryTimeMillis(Long expiryTimeMillis) {
		this.expiryTimeMillis = expiryTimeMillis;
		return this;
	}

	public Boolean getAutoRenewing() {
		return autoRenewing;
	}

	public SubscriptionPurchase setAutoRenewing(Boolean autoRenewing) {
		this.autoRenewing = autoRenewing;
		return this;
	}

	public Integer getPaymentState() {
		return paymentState;
	}

	public SubscriptionPurchase setPaymentState(Integer paymentState) {
		this.paymentState = paymentState;
		return this;
	}

	public Long getPriceAmountMicros() {
		return priceAmountMicros;
	}

	public SubscriptionPurchase setPriceAmountMicros(Long priceAmountMicros) {
		this.priceAmountMicros = priceAmountMicros;
		return this;
	}

	public String getPriceCurrencyCode() {
		return priceCurrencyCode;
	}

	public SubscriptionPurchase setPriceCurrencyCode(String priceCurrencyCode) {
		this.priceCurrencyCode = priceCurrencyCode;
		return this;
	}

	public String getDeveloperPayload() {
		return developerPayload;
	}

	public SubscriptionPurchase setDeveloperPayload(String developerPayload) {
		this.developerPayload = developerPayload;
		return this;
	}

	public IntroductoryPriceInfo getIntroductoryPriceInfo() {
		return introductoryPriceInfo;
	}

	public SubscriptionPurchase setIntroductoryPriceInfo(IntroductoryPriceInfo introductoryPriceInfo) {
		this.introductoryPriceInfo = introductoryPriceInfo;
		return this;
	}

	@Override
	public String toString() {
		return String.format("orderId=%s start=%s expiry=%s autoRenewing=%s paymentState=%s price=%s %s payload=%s intro=%s",
				orderId, startTimeMillis, expiryTimeMillis, autoRenewing, paymentState, priceAmountMicros, priceCurrencyCode,
				developerPayload, introductoryPriceInfo);
	}

	public static class IntroductoryPriceInfo {

		private Long introductoryPriceAmountMicros;
		private String introductoryPriceCurrencyCode;
		private Integer introductoryPriceCycles;
		private String introductoryPricePeriod;

		public Long getIntroductoryPriceAmountMicros() {
			return introductoryPriceAmountMicros;
		}

		public IntroductoryPriceInfo setIntroductoryPriceAmountMicros(Long introductoryPriceAmountMicros) {
			this.introductoryPriceAmountMicros = introductoryPriceAmountMicros;
			return this;
		}

		public String getIntroductoryPriceCurrencyCode() {
			return introductoryPriceCurrencyCode;
		}

		public IntroductoryPriceInfo setIntroductoryPriceCurrencyCode(String introductoryPriceCurrencyCode) {
			this.introductoryPriceCurrencyCode = introductoryPriceCurrencyCode;
			return this;
		}

		public Integer getIntroductoryPriceCycles() {
			return introductoryPriceCycles;
		}

		public IntroductoryPriceInfo setIntroductoryPriceCycles(Integer introductoryPriceCycles) {
			this.introductoryPriceCycles = introductoryPriceCycles;
			return this;
		}

		public String getIntroductoryPricePeriod() {
			return introductoryPricePeriod;
		}

		public IntroductoryPriceInfo setIntroductoryPricePeriod(String introductoryPricePeriod) {
			this.introductoryPricePeriod = introductoryPricePeriod;
			return this;
		}

		@Override
		public String toString() {
			return String.format("%s %s x%s %s", introductoryPriceAmountMicros, introductoryPriceCurrencyCode,
					introductoryPriceCycles, introductoryPricePeriod);
		}
	}
}
