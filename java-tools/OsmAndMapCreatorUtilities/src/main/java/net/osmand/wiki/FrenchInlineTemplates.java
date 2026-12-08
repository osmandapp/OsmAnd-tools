package net.osmand.wiki;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Inline templates of fr.wikipedia that carry words of the sentence: dates, centuries, ordinals, short words.
 * Without them the text reads "naît en .", "construite au ,".
 */
public class FrenchInlineTemplates {

	private static final Pattern ROMAN = Pattern.compile("[IVXLC]+");
	private static final String SUPERSCRIPT_DIGITS = "⁰¹²³⁴⁵⁶⁷⁸⁹";
	private static final String[] MONTHS = {"janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
			"septembre", "octobre", "novembre", "décembre"};
	private static final Pattern ROMAN_ORDINAL = Pattern.compile("[IVXLC]+(e|er)( siècle| millénaire)?");
	private static final Pattern ORDINAL = Pattern.compile("\\d+(e|er|re|ers|res|es)");

	public boolean append(String val, StringBuilder bld) {
		List<String> params = new ArrayList<>();
		String texte = null;
		for (String p : splitParams(val)) {
			int eq = p.indexOf('=');
			if (!params.isEmpty() && eq > 0 && !p.substring(0, eq).contains("[")) {
				if (p.substring(0, eq).trim().equals("texte")) {
					texte = p.substring(eq + 1).trim();
				}
			} else {
				params.add(p.trim());
			}
		}
		String name = params.get(0);
		String text = render(name, name.toLowerCase(Locale.ROOT), params, texte);
		if (text == null) {
			return false;
		}
		bld.append(renderNested(text));
		return true;
	}

	// {{nobr|{{XXe}} siècle}}: inner templates are rendered too, unknown ones are dropped
	private String renderNested(String text) {
		int end = text.indexOf("}}");
		while (end >= 0) {
			int start = text.lastIndexOf("{{", end);
			if (start < 0) {
				break;
			}
			StringBuilder inner = new StringBuilder();
			append(text.substring(start + 2, end), inner);
			text = text.substring(0, start) + inner + text.substring(end + 2);
			end = text.indexOf("}}");
		}
		return text;
	}

	private String render(String name, String lc, List<String> p, String texte) {
		switch (lc) {
			case "p.":
				return name;
			case "etc.":
				// written glued to the word: "des sols{{etc.}})"
				return ", etc.";
			case "terme défini":
				return arg(p, 1);
			case "s":
			case "s-":
				return p.size() > 1 ? century(p.get(1)) + " siècle" : null;
			case "s mini":
			case "s mini-":
				return p.size() > 1 ? century(p.get(1)) + " s." : null;
			case "sp":
			case "sp-":
				// {{sp-|XIII|-|XIV|s}}, {{sp-|XIII|et|XIV|s}}
				if (p.size() > 3) {
					String sep = p.get(2).equals("-") || p.get(2).equals("à") ? "-" : " " + p.get(2) + " ";
					boolean plural = !p.get(2).equals("ou");
					return century(p.get(1)) + sep + century(p.get(3)) + (plural ? " siècles" : " siècle");
				}
				return null;
			case "date":
			case "date-":
				return date(p);
			case "langue":
				return arg(p, 2);
			case "nobr":
			case "nowrap":
			case "lang-fr":
				return arg(p, 1);
			case "noble-":
			case "noble":
				// {{noble|Henri II (roi d'Angleterre)|Plantagenêt}}
				return p.size() > 1 ? (p.get(1).replaceAll(" \\([^)]*\\)$", "")
						+ (p.size() > 2 && !p.get(2).isEmpty() ? " " + p.get(2) : "")).trim() : null;
			case "unité":
			case "nombre":
				return unit(p);
			case "tmp":
				return p.size() > 2 ? p.get(1) + " " + p.get(2) : arg(p, 1);
			case "heure":
				return p.size() > 2 && !p.get(2).isEmpty() ? p.get(1) + " h " + p.get(2) : p.size() > 1 ? p.get(1) + " h" : null;
			case "citation":
				return p.size() > 1 ? "« " + p.get(1) + " »" : null;
			case "sandre":
				return texte != null ? texte : arg(p, 2);
			case "opération":
				return p.size() > 1 ? "opération " + p.get(1) : null;
			default:
				if (ORDINAL.matcher(name).matches()
						|| (ROMAN_ORDINAL.matcher(name).matches() && !name.startsWith("Le") && !name.startsWith("Ce"))) {
					// {{2e|armée}}, {{VIIIe}}, {{XIe siècle}}
					return p.size() > 1 && !p.get(1).isEmpty() ? name + " " + p.get(1) : name;
				}
				return null;
		}
	}

	private String century(String roman) {
		String r = roman.trim().toUpperCase(Locale.ROOT);
		if (!ROMAN.matcher(r).matches()) {
			return roman.trim();
		}
		return r + (r.equals("I") ? "er" : "e");
	}

	private String date(List<String> p) {
		if (p.size() < 2) {
			return null;
		}
		String date;
		if (p.get(1).contains(" ") || p.size() < 3) {
			// {{date|14 novembre 2010}}, {{date|14 novembre 2010|en musique}}
			date = p.get(1);
		} else {
			// {{date|1|janvier|2016}}, {{date|30|10|1859}}, {{date|1|janvier}}, {{date||mai|1594}}
			StringBuilder s = new StringBuilder();
			for (int i = 1; i < Math.min(4, p.size()); i++) {
				String part = p.get(i);
				if (i == 2 && part.matches("\\d{1,2}") && Integer.parseInt(part) >= 1 && Integer.parseInt(part) <= 12) {
					part = MONTHS[Integer.parseInt(part) - 1];
				}
				if (!part.isEmpty()) {
					s.append(s.length() > 0 ? " " : "").append(part);
				}
			}
			date = s.toString();
		}
		if (date.isEmpty()) {
			return null;
		}
		return date.startsWith("1 ") ? "1er" + date.substring(1) : date;
	}

	// {{unité|80|km}}, {{unité|1234|km|2}} -> 1234 km², {{unité|{{Population de France/dernière_pop}}|habitants}} -> ""
	private String unit(List<String> p) {
		if (p.size() < 2) {
			return null;
		}
		String value = renderNested(p.get(1)).trim();
		if (value.isEmpty()) {
			return "";
		}
		StringBuilder s = new StringBuilder(value);
		for (int i = 2; i < p.size(); i++) {
			String part = p.get(i);
			if (part.isEmpty()) {
				continue;
			}
			if (i > 2 && part.matches("-?\\d")) {
				for (char c : part.toCharArray()) {
					s.append(c == '-' ? '⁻' : SUPERSCRIPT_DIGITS.charAt(c - '0'));
				}
			} else {
				s.append(' ').append(part);
			}
		}
		return s.toString();
	}

	private String arg(List<String> p, int i) {
		return p.size() > i && !p.get(i).isEmpty() ? p.get(i) : null;
	}

	private List<String> splitParams(String val) {
		List<String> res = new ArrayList<>();
		int depth = 0;
		int start = 0;
		for (int i = 0; i < val.length(); i++) {
			char c = val.charAt(i);
			if ((c == '{' || c == '[') && i + 1 < val.length() && val.charAt(i + 1) == c) {
				depth++;
				i++;
			} else if ((c == '}' || c == ']') && i + 1 < val.length() && val.charAt(i + 1) == c && depth > 0) {
				depth--;
				i++;
			} else if (c == '|' && depth == 0) {
				res.add(val.substring(start, i));
				start = i + 1;
			}
		}
		res.add(val.substring(start));
		return res;
	}
}
