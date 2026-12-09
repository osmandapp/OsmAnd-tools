package net.osmand.mailsender;

import java.io.*;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.*;
import java.util.logging.Logger;
import org.apache.commons.csv.*;

import javax.annotation.Nullable;

import com.google.gson.Gson;
import com.sendgrid.Method;
import com.sendgrid.Request;
import com.sendgrid.Response;
import com.sendgrid.SendGrid;

import net.osmand.mailsender.data.BlockedUser;
import net.osmand.util.Algorithms;

public class EmailSenderMain {

    private final static Logger LOGGER = Logger.getLogger(EmailSenderMain.class.getName());
    private static final int LIMIT_SENDGRID_API = 500; // probably paging is needed use "offset": ..
    public static final String SENDGRID_SPAM_REPORTS = "suppression/spam_reports";
    private static SendGrid sendGridClient;

    private static class EmailParams {
    	String templateId = null;
        String mailingGroups = null;
        String topic = null;
        String runMode = null;
        String testAddresses = null;
        String subject = null;
        String mailFrom;
        int skipFirstEmails = 0;
        int sentSuccess = 0;
        int sentFailed = 0;
        int daySince = 0;
		String giveawaySeries;
		boolean updateBlockList = false;
		boolean bypassSendgridUnsubscribes = false;
		boolean bypassSendgridSpamReports = false;
		String unsubscribeFileName = null;
		String userIdsFileName = null;
		String userIds = null;
    }

    public static void main(String[] args) throws SQLException, IOException {
    	System.out.println("Send email utility");
        EmailParams p = new EmailParams();
        for (String arg : args) {
            String val = arg.substring(arg.indexOf("=") + 1);
            if (arg.startsWith("--id=")) {
                p.templateId = val;
            } else if (arg.startsWith("--groups=")) {
            	p.mailingGroups = val;
            } else if (arg.startsWith("--sender_mail=")) {
            	p.mailFrom = val;
            } else if (arg.startsWith("--giveaway-series=")) {
            	p.giveawaySeries = val;
            } else if (arg.startsWith("--subject=")) {
            	p.subject = val;
            } else if (arg.startsWith("--topic=")) {
            	p.topic = val;
            } else if (arg.startsWith("--run_opt=")) {
            	p.runMode = val;
            } else if (arg.startsWith("--test_addr=")) {
            	p.testAddresses = val;
            } else if (arg.startsWith("--since-days-ago=")) {
                p.daySince = Algorithms.parseIntSilently(val, 0);
            } else if (arg.startsWith("--skip-first-emails=")) {
                p.skipFirstEmails = Algorithms.parseIntSilently(val, 0);
            } else if (arg.equals("--update_block_list")) {
                p.updateBlockList = true;
            } else if (arg.equals("--bypass-sendgrid-unsubscribes")) {
                p.bypassSendgridUnsubscribes = true;
            } else if (arg.equals("--bypass-sendgrid-spam-reports")) {
                p.bypassSendgridSpamReports = true;
            } else if (arg.startsWith("--unsubscribe-from=")) {
	            p.unsubscribeFileName = val;
            } else if (arg.startsWith("--user-ids-from=")) {
	            p.userIdsFileName = val;
            }
        }
        if (p.userIdsFileName != null && !p.userIdsFileName.isEmpty()) {
            p.userIds = readUserIdsFile(p.userIdsFileName);
        }

        final String apiKey = System.getenv("SENDGRID_KEY");
        sendGridClient = new SendGrid(apiKey);

        Connection conn = getConnection();
		if (conn == null) {
			throw new RuntimeException("Please setup DB connection");
		}
		if (p.unsubscribeFileName != null) {
			parseFileAndUnsubscribe(p.unsubscribeFileName, conn);
		    conn.close();
			return;
		}
        if (p.updateBlockList) {
            updateUnsubscribed(conn);
            updateBlockList(conn);
            conn.close();
            return;
        }
        checkValidity(p);

        if (conn == null) {
            LOGGER.info("Can't connect to the database");
            System.exit(1);
        }

        Set<String> unsubscribedAndBlocked = getUnsubscribedAndBlocked(conn, p.topic);
        switch (p.runMode) {
            case "send_to_test_email_group":
                sendTestEmails(p, unsubscribedAndBlocked);
                break;
            case "print_statistics":
                printStats(conn, p, unsubscribedAndBlocked);
                break;
            case "send_to_production":
                sendProductionEmails(conn, p, unsubscribedAndBlocked);
                break;
        }
        conn.close();
    }

	private static void parseFileAndUnsubscribe(String fileName, Connection conn) throws IOException, SQLException {
		HashMap<String, String> bouncedEmailReason = new HashMap<>();
		String emailMatch = "^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$";
		InputStream is = (fileName.isEmpty() || "-".equals(fileName)) ? System.in : new FileInputStream(fileName);
		Scanner sc = new Scanner(is);
		while (sc.hasNextLine()) {
			String line = sc.nextLine();
			try {
				Iterable<CSVRecord> records = CSVFormat.DEFAULT.parse(new StringReader(line));
				for (CSVRecord record : records) {
					String email = null;
					List<String> reasons = new ArrayList<>();
					for (String field : record) {
						if (field.matches(emailMatch) && email == null) {
							email = field; // first field with valid email as a key
						} else {
							reasons.add(field);
						}
					}
					if (email != null) {
						bouncedEmailReason.put(email, String.join(", ", reasons));
					}
				}
			} catch (Exception e) {
				System.err.printf("WARN: invalid input (%s)\n", line);
			}
		}
		if (bouncedEmailReason.isEmpty()) {
			throw new RuntimeException("No valid e-mails read. Please specify as plain text or CSV format.");
		}
		updateBlockDbWithEmailReason(conn, bouncedEmailReason);
	}

	private static void updateBlockDbWithEmailReason(Connection conn, HashMap<String, String> bouncedEmailReason) throws SQLException {
		PreparedStatement ps = conn.prepareStatement("INSERT INTO email_blocked(email, reason, timestamp) " +
				"SELECT ?, ?, ? " +
				"WHERE NOT EXISTS (SELECT email FROM email_blocked WHERE email=?)");
		for (String email : bouncedEmailReason.keySet()) {
			String reason = bouncedEmailReason.get(email);
			ps.setString(1, email);
			ps.setString(2, reason);
			ps.setTimestamp(3, new Timestamp(System.currentTimeMillis()));
			ps.setString(4, email);
			ps.addBatch();
		}
		int[] batch = ps.executeBatch();
		ps.close();

		LOGGER.info(String.format("Got bounced emails with reasons: inserted %d of %d emails",
				sumBatch(batch), bouncedEmailReason.size()));
		replaceSpamOrMissingReason(conn, bouncedEmailReason);
	}

	private static void updateUnsubscribed(Connection conn) {
    	int offset = 0;
    	boolean repeat = true;
		while (repeat) {
			repeat = false;
			Request request = new Request();
			request.setMethod(Method.GET);
			request.setEndpoint("suppression/unsubscribes");
			request.addQueryParam("limit", LIMIT_SENDGRID_API + "");
			request.addQueryParam("offset", offset + "");
			try {
				int fetched = updateUnsubscribeDbFromResponse(sendGridClient.api(request), conn);
				repeat = fetched == LIMIT_SENDGRID_API;
				offset += LIMIT_SENDGRID_API;
			} catch (Exception e) {
				LOGGER.info(e.getMessage());
			}
		}
    }

    private static int updateUnsubscribeDbFromResponse(Response queryResponse, Connection conn) throws SQLException {
        String response = queryResponse.getBody();
        PreparedStatement ps = conn.prepareStatement("INSERT INTO email_unsubscribed(email, channel, timestamp) " +
                "SELECT ?, ?, ? " +
                "WHERE NOT EXISTS (SELECT email FROM email_unsubscribed WHERE email=? AND channel=?)");
        Gson gson = new Gson();
        BlockedUser[] users = gson.fromJson(response, BlockedUser[].class);
        int batchSize = 0;
        int updated = 0;
        for (BlockedUser user : users) {
            ps.setString(1, user.getEmail());
            ps.setString(2, "all");
            ps.setTimestamp(3, new Timestamp(System.currentTimeMillis()));
            ps.setString(4, user.getEmail());
            ps.setString(5, "all");
            ps.addBatch();
            if (++batchSize > 500) {
                int[] batch = ps.executeBatch();
                updated += sumBatch(batch);
            }
        }
        int[] batch = ps.executeBatch();
        updated += sumBatch(batch);
        ps.close();
        LOGGER.info(String.format("Updated unsubscribed from sendgrid: %d unsubscribed sendgrid, %d updated in db.", users.length, updated));
        return users.length;
    }

    private static void updateBlockList(Connection conn)  {
        String[] blockList = new String[] {"suppression/blocks", "suppression/bounces",
                SENDGRID_SPAM_REPORTS, "suppression/invalid_emails"};
        for (String blockGroup : blockList) {
        	int offset = 0;
        	boolean repeat = true;
			while (repeat) {
				repeat = false;
				Request request = new Request();
				request.setMethod(Method.GET);
				request.addQueryParam("limit", LIMIT_SENDGRID_API + "");
				request.addQueryParam("offset", offset + "");
				request.setEndpoint(blockGroup);
				try {
					int fetched = updateBlockDbFromResponse(sendGridClient.api(request), conn, blockGroup);
					repeat = fetched == LIMIT_SENDGRID_API;
					offset += LIMIT_SENDGRID_API;
				} catch (Exception e) {
					LOGGER.info(e.getMessage());
				}
			}
        }

    }

    private static int updateBlockDbFromResponse(Response queryResponse, Connection conn, String blockGroup) throws SQLException {
        String response = queryResponse.getBody();
        PreparedStatement ps = conn.prepareStatement("INSERT INTO email_blocked(email, reason, timestamp) " +
                "SELECT ?, ?, ? " +
                "WHERE NOT EXISTS (SELECT email FROM email_blocked WHERE email=?)");
        Gson gson = new Gson();
        BlockedUser[] users = gson.fromJson(response, BlockedUser[].class);
        int batchSize = 0;
        int updated = 0;
        Map<String, String> emailReason = new LinkedHashMap<>();
        for (BlockedUser user : users) {
            String reason = user.getReason() != null ? user.getReason() : blockGroup;
            emailReason.put(user.getEmail(), reason);
            ps.setString(1, user.getEmail());
            ps.setString(2, reason);
            ps.setTimestamp(3, new Timestamp(System.currentTimeMillis()));
            ps.setString(4, user.getEmail());
            ps.addBatch();
            if (++batchSize > 500) {
                int[] batch = ps.executeBatch();
                updated += sumBatch(batch);
            }
        }
        int[] batch = ps.executeBatch();
        updated += sumBatch(batch);
        ps.close();
        LOGGER.info(String.format("Updated blocked %s from sendgrid: %d blocked sendgrid, %d updated in db.", blockGroup, users.length, updated));
        replaceSpamOrMissingReason(conn, emailReason);
        return users.length;
    }

    private static void replaceSpamOrMissingReason(Connection conn, Map<String, String> emailReason) throws SQLException {
        PreparedStatement ps = conn.prepareStatement(
                "UPDATE email_blocked SET reason=? WHERE email=? AND (reason IS NULL OR reason=?)");
        for (Map.Entry<String, String> entry : emailReason.entrySet()) {
            ps.setString(1, entry.getValue());
            ps.setString(2, entry.getKey());
            ps.setString(3, SENDGRID_SPAM_REPORTS);
            ps.addBatch();
        }
        int replaced = sumBatch(ps.executeBatch());
        ps.close();
        LOGGER.info(String.format("Replaced missing or spam report reasons: %d in db.", replaced));
    }

	private static int sumBatch(int[] batch) {
		int s = 0;
		for (int i = 0; i < batch.length; i++) {
			s += batch[i];
		}
		return s;
	}

	private static void sendProductionEmails(Connection conn, EmailParams p, Set<String> unsubscribed) throws SQLException {
		if (p.userIds != null && !p.userIds.isEmpty()) {
			sendByUserIds(conn, p, unsubscribed);
		} else {
			sendByGroups(conn, p, unsubscribed);
		}
		LOGGER.warning(String.format("Sending mails finished: %d success, %d failed", p.sentSuccess, p.sentFailed));
	}

	private static void sendByUserIds(Connection conn, EmailParams p, Set<String> unsubscribed) throws SQLException {
		for (String userId : p.userIds.split(",")) {
			sendFiltered(getEmailByUserId(conn, userId.trim()), p, unsubscribed);
		}
	}

	private static void sendByGroups(Connection conn, EmailParams p, Set<String> unsubscribed) throws SQLException {
		String query = buildQuery(false, p.mailingGroups, p.daySince);
		LOGGER.info("SQL query is " + query);
		PreparedStatement ps = conn.prepareStatement(query);
		ResultSet resultSet = ps.executeQuery();
		while (resultSet.next()) {
			sendFiltered(resultSet.getString(1), p, unsubscribed);
		}
		resultSet.close();
		ps.close();
	}

	private static void sendFiltered(String address, EmailParams p, Set<String> unsubscribed) {
		if (Algorithms.isEmpty(address)) {
			return;
		}
		if (!unsubscribed.contains(EmailSenderTemplate.trimLowerCaseEmail(address))) {
			sendMail(address, p);
		} else {
			LOGGER.info("Skip unsubscribed email: " + address.replaceFirst(".....", "....."));
		}
	}

    // 	email_free_users_android, email_free_users_ios, supporters, osm_recipients (deprecated)
	private static String buildQuery(boolean count, String mailingGroups, int daysSince) {
		String[] groups = mailingGroups.split(",");
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < groups.length; i++) {
			if (i > 0) {
				sb.append(" UNION ");
			}
			sb.append("SELECT ");
			String group = groups[i].trim();
			if(count) {
				sb.append(String.format(" '%s', count(*) ", group));
			} else {
				sb.append((group.equals("supporters") ? "useremail" : "email"));
			}
			sb.append(" FROM ");
			if (group.startsWith("email_free")) {
				sb.append(" email_free_users ");
				if (!group.contains("ios")) {
					sb.append(" WHERE (os <> 'ios' or os is null) ");
				} else {
					sb.append(" WHERE (os = 'ios') ");
				}
				if(daysSince > 0 && !group.equals("supporters")) {
					sb.append(" and updatetime > now() - interval '" + daysSince + "' day ");
				}
			} else {
				sb.append(group);
			}
		}
		return sb.toString();
	}

    private static void printStats(Connection conn, EmailParams p, Set<String> unsubscribed ) throws SQLException {
    	String query = buildQuery(true, p.mailingGroups, p.daySince);
        LOGGER.info("TEST SQL query for the databases: " + query);
        PreparedStatement prep = conn.prepareStatement(query);
        ResultSet rs = prep.executeQuery();
        int total = 0;
        while (rs.next()) {
            total += rs.getInt(2);
            LOGGER.info("Total in the group '" + rs.getString(1) +"' : " + rs.getInt(2));
        }
        rs.close();
        prep.close();
        LOGGER.info("Total: " + total);

        LOGGER.info("Blocked/unsubscribed for selected topic: " + unsubscribed.size());

        prep = conn.prepareStatement("SELECT count(*) FROM email_unsubscribed");
        rs = prep.executeQuery();
        int count = 0;
        while (rs.next()) {
            count = rs.getInt(1);
        }
        LOGGER.info("Total Unsubscribed: " + count);
        prep.close();
        rs.close();
        count = 0;

        prep = conn.prepareStatement("SELECT count(*) FROM email_blocked");
        rs = prep.executeQuery();
        while (rs.next()) {
            count = rs.getInt(1);
        }
        LOGGER.info("Total Blocked: " + count);
    }

	private static void sendTestEmails(EmailParams p, Set<String> unsubscribed) {
		LOGGER.info("Sending test messages...");
		for (String recipient : p.testAddresses.split(",")) {
			sendMail(recipient.trim(), p);
		}
	}

    private static String readUserIdsFile(String fileName) throws IOException {
        InputStream is = "-".equals(fileName) ? System.in : new FileInputStream(fileName);
        Scanner sc = new Scanner(is);
        StringBuilder sb = new StringBuilder();
        while (sc.hasNextLine()) {
            for (String token : sc.nextLine().split("[,\\s]+")) {
                if (!token.isEmpty()) {
                    if (sb.length() > 0) {
                        sb.append(",");
                    }
                    sb.append(token);
                }
            }
        }
        if (is != System.in) {
            is.close();
        }
        return sb.toString();
    }

    private static String getEmailByUserId(Connection conn, String userId) throws SQLException {
        long id;
        try {
            id = Long.parseLong(userId);
        } catch (NumberFormatException e) {
            LOGGER.warning("Invalid user id: " + userId);
            return null;
        }
        PreparedStatement ps = conn.prepareStatement("SELECT email FROM user_accounts WHERE id = ?");
        ps.setLong(1, id);
        ResultSet rs = ps.executeQuery();
        String email = rs.next() ? rs.getString(1) : null;
        rs.close();
        ps.close();
        if (email == null) {
            LOGGER.warning("User id not found in user_accounts: " + userId);
        }
        return email;
    }

	private static void checkValidity(EmailParams p) {
		if (p.templateId == null || p.mailingGroups == null
				|| p.mailFrom == null || p.topic == null || p.runMode == null || p.templateId.isEmpty()
				|| p.mailFrom.isEmpty()
				|| p.topic.isEmpty() || p.runMode.isEmpty()) {
			printUsage();
			throw new RuntimeException("Correct arguments weren't supplied");
		}
		if ((p.giveawaySeries == null || p.giveawaySeries.length() == 0) && "giveaway".equals(p.topic)) {
			throw new RuntimeException("Giveaway series is required");
		}
		if (p.runMode.equals("send_to_test_email_group") &&
				(p.testAddresses == null || p.testAddresses.isEmpty())) {
			throw new RuntimeException("Test email group wasn't specified in test sending mode.");
		}
		if (p.bypassSendgridUnsubscribes && !p.runMode.equals("send_to_test_email_group")) {
			throw new RuntimeException("--bypass-sendgrid-unsubscribes works only in test sending mode.");
		}
		if (p.bypassSendgridSpamReports && !p.runMode.equals("send_to_test_email_group")) {
			throw new RuntimeException("--bypass-sendgrid-spam-reports works only in test sending mode.");
		}
	}

    private static Set<String> getUnsubscribedAndBlocked(Connection conn, String topic) throws SQLException {
        PreparedStatement ps = conn.prepareStatement("SELECT email FROM email_unsubscribed WHERE channel=? OR channel='all' UNION " +
                "SELECT email FROM email_blocked");
        ps.setString(1, topic);
        ResultSet rs = ps.executeQuery();
        Set<String> res = new HashSet<>();
        while (rs.next()) {
            res.add(EmailSenderTemplate.trimLowerCaseEmail(rs.getString(1)));
        }
        ps.close();
        rs.close();
        return res;
    }

    private static void printUsage() {
        LOGGER.info("Usage: id=$TEMPLATE_ID groups=$GROUP_NAMES sender_mail=$SENDER_EMAIL topic=$TOPIC run_opt=$RUN_OPTIONS test_addr=$TEST_EMAIL_GROUP");
        System.exit(1);
    }

    @Nullable
    private static Connection getConnection() {
        String url = System.getenv("DB_CONN");
        String user = System.getenv("DB_USER");
        String password = System.getenv("DB_PWD");

        try {
            return  DriverManager.getConnection(url, user, password);
        } catch (SQLException e) {
            System.out.println(e.getMessage());
        }
        return null;
    }

	private static void sendMail(String mailTo, EmailParams p) {
		if (mailTo == null || mailTo.isEmpty()) {
			return;
		}

		EmailSenderTemplate sender = new EmailSenderTemplate()
				.load(p.templateId) // should be "marketing/giveaway" for OsmAnd giveaway campaign
				.set("UNSUBGROUP", p.topic)
				.from(p.mailFrom)
				.name("OsmAnd")
				.to(mailTo);

		String logMailTo = sender.concealEmail(mailTo);

		if (sender.hasEmptyToList()) {
			LOGGER.info("Skip mail to: " + logMailTo + " due to EXCLUDE_DOMAINS");
			return;
		}

		if (p.subject != null) {
			sender.subject(p.subject);
		}

		if (p.bypassSendgridUnsubscribes) {
			sender.bypassSendgridUnsubscribes();
		}

		if (p.bypassSendgridSpamReports) {
			sender.bypassSendgridSpamReports();
		}

		if ("giveaway".equals(p.topic)) {
			sender.set("GIVEAWAY_SERIES", p.giveawaySeries);
		}

		if (p.skipFirstEmails > 0 && p.sentSuccess < p.skipFirstEmails) {
			p.sentSuccess++;
			LOGGER.info(String.format(
					"Skip mail to: %s due to skipFirstEmails [%d/%d]", logMailTo, p.sentSuccess, p.skipFirstEmails));
			return;
		}

		boolean ok = sender.send().isSuccess();

		if (ok) {
			p.sentSuccess++;
		} else {
			p.sentFailed++;
		}

		LOGGER.info(String.format(
				"Sending mail to: %s (%b) [%d success, %d failed]", logMailTo, ok, p.sentSuccess, p.sentFailed));
	}
}
