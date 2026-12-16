package net.osmand.server.controllers.user;

import jakarta.servlet.http.HttpServletRequest;
import net.osmand.mailsender.EmailSenderTemplate;
import net.osmand.server.PurchasesDataLoader;
import net.osmand.server.api.repo.DeviceSubscriptionsRepository;
import net.osmand.server.api.repo.OrderInfoRepository;
import net.osmand.server.api.repo.CloudUsersRepository;
import net.osmand.server.api.services.AdminService;
import net.osmand.server.api.services.AdminService.Purchase;
import net.osmand.server.WebSecurityConfiguration;
import net.osmand.server.api.services.AppleOrderLookupService;
import net.osmand.server.api.services.EmailSenderService;
import net.osmand.server.api.services.OrderManagementService;
import net.osmand.server.api.services.UserdataService;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.List;
import java.util.UUID;

import static net.osmand.purchases.PurchaseHelper.PLATFORM_FASTSPRING;


@Controller
@RequestMapping("/admin/order-mgmt")
public class OrderManagementController {

	private static final Log LOG = LogFactory.getLog(OrderManagementController.class);

	@Autowired
	OrderManagementService orderManagementService;

	@Autowired
	AppleOrderLookupService appleOrderLookupService;

	@Autowired
	private CloudUsersRepository usersRepository;

	@Autowired
	private UserdataService userdataService;

	@Autowired
	private DeviceSubscriptionsRepository subscriptionsRepository;

	@Autowired
	private PurchasesDataLoader purchasesDataLoader;


	@Autowired
	private HttpServletRequest request;

	@GetMapping(path = { "", "/" })
	public String orderManagementPage() {
		return "admin/order-management";
	}

	@GetMapping(value = "/orders", produces = MediaType.APPLICATION_JSON_VALUE)
	@ResponseBody
	public List<AdminService.Purchase> orders(
			@RequestParam(name = "text", required = false) String text,
			@RequestParam(name = "limit", defaultValue = "25") int limit) {
		if (StringUtils.isBlank(text)) {
			return Collections.emptyList();
		}
		String trimmed = text.trim();
		String stripped = trimmed.replace("%", "").replace("_", "");
		if (stripped.length() < 4) {
			return Collections.emptyList();
		}
		List<AdminService.Purchase> purchases = orderManagementService.searchPurchases(trimmed, limit);
		purchases.forEach(OrderManagementController::shortenToken);
		if (purchases.isEmpty()) {
			List<CloudUsersRepository.CloudUser> users = usersRepository.findByEmailStartingWith(text, PageRequest.of(0, limit));
			users.forEach(u -> purchases.add(orderManagementService.toPurchase(u)));
		}
		return purchases;
	}

	/**
	 * Resolves an Apple order id from the customer's receipt email (MXXXXXXXXX) into the purchases we
	 * store: Apple purchases are keyed by original_transaction_id, which is not in that email.
	 */
	@GetMapping(value = "/orders/apple-lookup", produces = MediaType.APPLICATION_JSON_VALUE)
	@ResponseBody
	public ResponseEntity<AppleOrderLookupService.AppleOrderLookup> appleOrderLookup(
			@RequestParam(name = "orderId") String orderId) {
		if (StringUtils.isBlank(orderId)) {
			return ResponseEntity.badRequest().build();
		}
		AppleOrderLookupService.AppleOrderLookup lookup = appleOrderLookupService.lookup(orderId.trim());
		for (Purchase p : lookup.purchases) {
			shortenToken(p);
		}
		return ResponseEntity.ok(lookup);
	}

	@GetMapping("/skus")
	@ResponseBody
	public List<String> getSkus(@RequestParam boolean isSub,
	                            @RequestParam boolean isInApp,
	                            @RequestParam(defaultValue = "all") String platform) {
		return orderManagementService.getSkus(isSub, isInApp, platform, purchasesDataLoader);
	}

	@PostMapping("/orders/register")
	@ResponseBody
	public ResponseEntity<?> registerOrder(
			@RequestParam String email,
			@RequestParam String sku,
			@RequestParam(required = false) Integer period,
			@RequestParam(required = false) String interval,
			@RequestParam String orderId,
			@RequestParam String purchaseToken,
			@RequestParam boolean isSubscription) {

		email = EmailSenderTemplate.trimLowerCaseEmail(email);
		if (usersRepository.findByEmailIgnoreCase(email) == null) {
			return ResponseEntity
					.status(HttpStatus.BAD_REQUEST)
					.body("User with email “" + email + "” not found");
		}

		if (orderManagementService.orderWithSkuExists(orderId, sku)) {
			return ResponseEntity
					.status(HttpStatus.BAD_REQUEST)
					.body("Order ID “" + orderId + "” already exists");
		}

		try {
			orderManagementService.registerNewOrder(email, sku, period, interval, orderId, purchaseToken, isSubscription);
			List<AdminService.Purchase> pList = orderManagementService.findPurchaseByOrderAndSku(orderId, sku);
			if (pList.isEmpty()) {
				return ResponseEntity
						.status(HttpStatus.BAD_REQUEST)
						.body("Order ID “" + orderId + "” not found");
			}
			return ResponseEntity.ok(pList);
		} catch (IllegalArgumentException e) {
			return ResponseEntity
					.status(HttpStatus.BAD_REQUEST)
					.body(e.getMessage());
		}
	}

	@GetMapping("/orders/versions")
	@ResponseBody
	public List<OrderInfoRepository.OrderInfoDto> versions(@RequestParam String sku, @RequestParam String orderId) {
		return orderManagementService.listOrderVersions(sku, orderId);
	}

	@PostMapping("/orders/versions/create")
	@ResponseBody
	public ResponseEntity<String> create(@RequestParam String sku,
	                                     @RequestParam String orderId,
	                                     @RequestBody String info) {
		boolean create = orderManagementService.saveNewOrderVersion(sku, orderId, info);
		if (!create) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("Order version already exists");
		}
		return ResponseEntity.ok("Order version created");
	}

	private static void shortenToken(Purchase p) {
		if (p.purchaseToken != null && p.purchaseToken.length() > 50) {
			p.purchaseToken = p.purchaseToken.substring(0, 50) + "...";
		}
	}

	@GetMapping("/generate-order-id")
	@ResponseBody
	public String generateOrderId() {
		String orderId;
		do {
			orderId = UUID.randomUUID().toString();
		} while (!subscriptionsRepository.findByOrderId(orderId).isEmpty());
		return orderId;
	}

	@PostMapping("/orders/revalidate")
	@ResponseBody
	public ResponseEntity<String> revalidateFastspring(@RequestParam String sku, @RequestParam String orderId) {
		List<AdminService.Purchase> pList = orderManagementService.findPurchaseByOrderAndSku(orderId, sku);
		if (pList.isEmpty()) {
			return ResponseEntity.notFound().build();
		}

		pList.forEach(purchase -> {
			if (!sku.toLowerCase().contains(PLATFORM_FASTSPRING)) {
				return;
			}
			orderManagementService.revalidateFastspringPurchase(purchase);
		});

		return ResponseEntity.ok().build();
	}

	@PostMapping("/cloud/web-link")
	@PreAuthorize("hasAnyAuthority(T(net.osmand.server.WebSecurityConfiguration).ROLE_ADMIN, T(net.osmand.server.WebSecurityConfiguration).ROLE_SUPPORT)")
	@ResponseBody
	public ResponseEntity<?> createWebLoginLink(Authentication auth, @RequestParam String email) {
		CloudUsersRepository.CloudUser pu = usersRepository.findByEmailIgnoreCase(EmailSenderTemplate.trimLowerCaseEmail(email));
		if (pu == null) {
			return ResponseEntity.status(HttpStatus.NOT_FOUND).body("OsmAnd Cloud account not found");
		}
		Date validFrom = userdataService.createWebLoginLink(pu);
		if (validFrom == null) {
			return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
					.body("The owner email was not sent, the link was not created");
		}
		LOG.info("web-link: created by " + EmailSenderService.shortenEmail(auth.getName()) + " for " + EmailSenderService.shortenEmail(pu.email));
		Map<String, Object> res = new LinkedHashMap<>();
		res.put("url", userdataService.getWebLinkUrl(pu));
		res.put("validFrom", validFrom);
		res.put("validTo", new Date(pu.webLinkTime.getTime() + UserdataService.WEB_LINK_VALID_TO));
		return ResponseEntity.ok(res);
	}

	@PostMapping("/orders/valid")
	@PreAuthorize("hasAnyAuthority(T(net.osmand.server.WebSecurityConfiguration).ROLE_ADMIN, T(net.osmand.server.WebSecurityConfiguration).ROLE_SUPPORT)")
	@ResponseBody
	public ResponseEntity<String> updatePurchaseValidStatus(Authentication auth,
	                                                        @RequestParam String sku,
	                                                        @RequestParam String orderId,
	                                                        @RequestParam boolean valid) {
		if (StringUtils.isBlank(sku) || StringUtils.isBlank(orderId)) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("sku and orderId are required");
		}
		if (!(auth.getPrincipal() instanceof WebSecurityConfiguration.OsmAndProUser user)) {
			return ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
		}
		int cloudUserId = user.getUserDevice().userid;
		if (!orderManagementService.updatePurchaseValidation(orderId.trim(), sku.trim(), valid, cloudUserId)) {
			return ResponseEntity.notFound().build();
		}
		return ResponseEntity.ok().build();
	}

	@GetMapping("/cloud/user")
	@PreAuthorize("hasAnyAuthority(T(net.osmand.server.WebSecurityConfiguration).ROLE_ADMIN, T(net.osmand.server.WebSecurityConfiguration).ROLE_SUPPORT)")
	@ResponseBody
	public ResponseEntity<?> cloudUser(@RequestParam int id) {
		CloudUsersRepository.CloudUser pu = usersRepository.findById(id);
		if (pu == null) {
			return ResponseEntity.status(HttpStatus.NOT_FOUND).body("OsmAnd Cloud account not found");
		}
		Map<String, Object> res = new LinkedHashMap<>();
		res.put("id", pu.id);
		res.put("email", pu.email);
		return ResponseEntity.ok(res);
	}

	@PostMapping("/orders/link-user")
	@PreAuthorize("hasAnyAuthority(T(net.osmand.server.WebSecurityConfiguration).ROLE_ADMIN, T(net.osmand.server.WebSecurityConfiguration).ROLE_SUPPORT)")
	@ResponseBody
	public ResponseEntity<String> linkPurchaseToUser(Authentication auth,
	                                                 @RequestParam String sku,
	                                                 @RequestParam String orderId,
	                                                 @RequestParam int userId) {
		if (StringUtils.isBlank(sku) || StringUtils.isBlank(orderId)) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("sku and orderId are required");
		}
		try {
			orderManagementService.linkPurchaseToUser(orderId.trim(), sku.trim(), userId);
		} catch (IllegalArgumentException e) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
		}
		LOG.info("link-user: " + EmailSenderService.shortenEmail(auth.getName()) + " linked " + sku + " / " + orderId + " to user " + userId);
		return ResponseEntity.ok().build();
	}

	@GetMapping("/orders/extend/preview")
	@PreAuthorize("hasAnyAuthority(T(net.osmand.server.WebSecurityConfiguration).ROLE_ADMIN, T(net.osmand.server.WebSecurityConfiguration).ROLE_SUPPORT)")
	@ResponseBody
	public ResponseEntity<?> previewSubscriptionExtension(@RequestParam String sku,
	                                                      @RequestParam String orderId,
	                                                      @RequestParam int days) {
		if (StringUtils.isBlank(sku) || StringUtils.isBlank(orderId)) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("sku and orderId are required");
		}
		try {
			// asks the store and changes nothing: Google checks the extension with validateOnly, Apple only returns the current date
			return ResponseEntity.ok(orderManagementService.previewSubscriptionExtension(orderId.trim(), sku.trim(), days));
		} catch (IOException | RuntimeException e) {
			return extensionError("preview", sku, orderId, e);
		}
	}

	@PostMapping("/orders/extend")
	@PreAuthorize("hasAnyAuthority(T(net.osmand.server.WebSecurityConfiguration).ROLE_ADMIN, T(net.osmand.server.WebSecurityConfiguration).ROLE_SUPPORT)")
	@ResponseBody
	public ResponseEntity<?> extendSubscription(Authentication auth,
	                                            @RequestParam String sku,
	                                            @RequestParam String orderId,
	                                            @RequestParam int days,
	                                            @RequestParam int reason,
	                                            @RequestParam String note,
	                                            @RequestParam long previewedExpireTime) {
		if (StringUtils.isBlank(sku) || StringUtils.isBlank(orderId)) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body("sku and orderId are required");
		}
		OrderManagementService.SubscriptionExtensionResult extension;
		try {
			extension = orderManagementService.extendSubscription(orderId.trim(), sku.trim(), days, reason, note, previewedExpireTime);
		} catch (IOException | RuntimeException e) {
			return extensionError("extend", sku, orderId, e);
		}
		LOG.info("extend: " + EmailSenderService.shortenEmail(auth.getName()) + " extended " + sku + " / " + orderId + " by " + days + " days");

		return ResponseEntity.ok(extension);
	}

	// 5xx answers under /admin/ don't reach the page, so the error text goes back as 400
	private static ResponseEntity<String> extensionError(String action, String sku, String orderId, Exception e) {
		if (e instanceof IllegalArgumentException) {
			return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
		}
		LOG.error(action + ": " + sku + " / " + orderId + " failed: " + e.getMessage(), e);
		String message = e instanceof IOException || e instanceof IllegalStateException ? e.getMessage() : e.toString();

		return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(message);
	}
}
