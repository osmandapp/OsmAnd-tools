package net.osmand.obf.preparation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import net.osmand.util.OpeningHoursParser;
import net.osmand.util.OpeningHoursParser.OpeningHours;

public class ConditionalRestrictions {

	private static final String DAY = "Mo|Tu|We|Th|Fr|Sa|Su|PH|SH";
	private static final String MONTH = "Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec";
	private static final Pattern TIME_CONDITION = Pattern.compile(
			"(?:(?:" + DAY + "|" + MONTH + "|off|\\d{1,4})(?![A-Za-z])|[-\\s:,;])+");

	private ConditionalRestrictions() {
	}

	/**
	 * Only conditions on time are returned: OpeningHoursParser skips the words it does not know, so a comment, a
	 * weight or a vehicle would turn into a restriction that is always on.
	 * @return pairs of restriction type and opening hours, "no_left_turn @ (Mo-Fr 07:00-09:00)" gives
	 * "no_left_turn" and "Mo-Fr 07:00-09:00"
	 */
	public static List<Map.Entry<String, String>> parse(String value) {
		List<Map.Entry<String, String>> res = new ArrayList<>();
		if (value == null) {
			return res;
		}
		for (String part : value.split("\\)\\s*;")) {
			int at = part.indexOf('@');
			if (at <= 0) {
				continue;
			}
			String condition = part.substring(at + 1).replaceAll("^[\\s(]+|[\\s);]+$", "");
			if (isTimeCondition(condition)) {
				res.add(Map.entry(part.substring(0, at).trim(), condition));
			}
		}
		return res;
	}

	public static String normalizeExcept(String value) {
		if (value == null) {
			return null;
		}
		String except = Arrays.stream(value.split("[;,]")).map(s -> s.trim().toLowerCase())
				.filter(s -> !s.isEmpty()).distinct().collect(Collectors.joining(";"));
		return except.isEmpty() ? null : except;
	}

	private static boolean isTimeCondition(String condition) {
		if (!TIME_CONDITION.matcher(condition).matches()) {
			return false;
		}
		OpeningHours hours = OpeningHoursParser.parseOpenedHours(condition);
		return hours != null && !hours.isOpened24_7(OpeningHours.ALL_SEQUENCES);
	}
}
