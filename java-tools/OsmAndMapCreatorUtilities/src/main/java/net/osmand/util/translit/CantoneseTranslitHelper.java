package net.osmand.util.translit;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CantoneseTranslitHelper {

	private static final String HAN = "\\u4E00-\\u9FFF";
	private static final Pattern HAN_THEN_LATIN = Pattern.compile(
			"([^" + HAN + "]*)[" + HAN + "](?:.*[" + HAN + "])?[^\\p{L}\\p{N}\\s]*\\s+([^" + HAN + "]*\\p{IsLatin}{3}[^" + HAN + "]*)");
	private static final Pattern LATIN_WORD = Pattern.compile("\\p{IsLatin}{3}");
	private static final Pattern BLOCK_ONLY = Pattern.compile("(?:Bloco|Block|Fase|Phase|Tower|Torre)\\s+\\S+");
	private static final Pattern LETTER_OR_DIGIT = Pattern.compile("[\\p{L}\\p{N}]");

	private static final String[][] PLACES = {
			{"香港", "Hong Kong"}, {"九龍", "Kowloon"}, {"九龙", "Kowloon"}, {"旺角", "Mong Kok"},
			{"澳門", "Macau"}, {"澳门", "Macau"}
	};
	private static final Map<Character, String> SPELLINGS = readSpellings();

	private CantoneseTranslitHelper() {
	}

	/** @return null when the name has no Han characters */
	public static String getEnglishTransliteration(String name) {
		if (hanCount(name) == 0) {
			return null;
		}
		Matcher m = HAN_THEN_LATIN.matcher(name);
		if (m.matches() && !LATIN_WORD.matcher(m.group(1)).find()
				&& !(BLOCK_ONLY.matcher(m.group(2).trim()).matches() && hanCount(name) > 3)) {
			String prefix = m.group(1).trim();
			String latin = m.group(2).trim();
			boolean usePrefix = LETTER_OR_DIGIT.matcher(prefix).find() && !latin.endsWith(prefix);
			return usePrefix ? prefix + " " + latin : latin;
		}
		return romanize(name);
	}

	private static long hanCount(String name) {
		return name.chars().filter(c -> SPELLINGS.containsKey((char) c)).count();
	}

	private static String romanize(String name) {
		StringBuilder latin = new StringBuilder();
		boolean afterHan = false;
		for (int i = 0; i < name.length(); ) {
			String spelling = SPELLINGS.get(name.charAt(i));
			int length = 1;
			for (String[] place : PLACES) {
				if (name.startsWith(place[0], i)) {
					spelling = place[1];
					length = place[0].length();
				}
			}
			boolean han = spelling != null;
			boolean word = han || Character.isLetterOrDigit(name.charAt(i)) || name.charAt(i) == '(';
			if (word && (han || afterHan) && latin.length() > 0
					&& Character.isLetterOrDigit(latin.charAt(latin.length() - 1))) {
				latin.append(' ');
			}
			latin.append(han ? spelling : name.substring(i, i + 1));
			afterHan = han;
			i += length;
		}
		return latin.toString();
	}

	private static Map<Character, String> readSpellings() {
		Map<Character, String> spellings = new HashMap<>();
		try (BufferedReader reader = new BufferedReader(new InputStreamReader(
				CantoneseTranslitHelper.class.getResourceAsStream("cantonese.txt"), StandardCharsets.UTF_8))) {
			String line;
			while ((line = reader.readLine()) != null) {
				int tab = line.indexOf('\t');
				if (tab > 0) {
					String spelling = line.substring(0, tab);
					line.substring(tab + 1).chars().forEach(c -> spellings.put((char) c, spelling));
				}
			}
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
		return spellings;
	}
}
