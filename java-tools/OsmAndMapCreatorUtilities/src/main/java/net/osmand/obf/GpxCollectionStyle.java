package net.osmand.obf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import net.osmand.data.Amenity;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.primitives.Track;
import net.osmand.shared.gpx.primitives.TrkSegment;
import net.osmand.shared.gpx.primitives.WptPt;
import net.osmand.util.Algorithms;

public class GpxCollectionStyle {

	private static final String[] COLORS = {"#ff0000", "#0000ff", "#800080", "#00842b", "#ff7200", "#964b00"};
	private static final double CELL_DEGREES = 0.04;
	private static final int MAX_SHORT_NAME_LENGTH = 3;
	private static final Pattern NUMBERED_NAME = Pattern.compile("^(\\D*\\p{L}\\D*)0*([1-9]\\d{0,2})(?!\\d)");

	private static class TrackStyle {
		private String prefix;
		private String number;
		private String color;
		private boolean replaceColor;
	}

	private final Map<String, List<TrackStyle>> stylesByFile = new HashMap<>();
	private final Map<String, Set<String>> numbersByPrefix = new HashMap<>();
	private final Set<String> ambiguousPrefixes = new HashSet<>();
	private final Map<Long, Integer> colorsByCell = new HashMap<>();
	private final int[] colorUsage = new int[COLORS.length];
	private int tracksCount;

	public void addFile(@Nonnull String fileKey, @Nonnull String defaultName, @Nonnull GpxFile gpxFile) {
		List<TrackStyle> styles = new ArrayList<>();
		boolean split = isSplitByTracks(gpxFile);
		boolean replaceColor = split && hasSameColorInAllTracks(gpxFile);
		List<List<Track>> groups = new ArrayList<>();
		if (split) {
			gpxFile.getTracks().forEach(track -> groups.add(List.of(track)));
		} else {
			groups.add(gpxFile.getTracks());
		}
		for (List<Track> tracks : groups) {
			TrackStyle style = new TrackStyle();
			styles.add(style);
			Set<Long> cells = getCells(tracks);
			if (!cells.isEmpty()) {
				tracksCount++;
				style.replaceColor = replaceColor;
				style.color = assignColor(cells);
				String trackName = tracks.size() == 1 ? tracks.get(0).getName() : null;
				parseNumber(style, Algorithms.isEmpty(trackName) ? defaultName : trackName);
			}
		}
		stylesByFile.put(fileKey, styles);
	}

	@Nonnull
	public List<GpxFile> applyStyle(@Nonnull String fileKey, @Nonnull GpxFile gpxFile) {
		List<TrackStyle> styles = stylesByFile.get(fileKey);
		if (tracksCount < 2 || styles == null) {
			return List.of(gpxFile);
		}
		if (!isSplitByTracks(gpxFile)) {
			applyStyle(styles.get(0), gpxFile);
			return List.of(gpxFile);
		}
		List<GpxFile> result = new ArrayList<>();
		List<Track> tracks = new ArrayList<>(gpxFile.getTracks());
		for (int i = 0; i < tracks.size(); i++) {
			GpxFile trackFile = new GpxFile(gpxFile.getAuthor());
			trackFile.setMetadata(gpxFile.getMetadata());
			trackFile.setModifiedTime(gpxFile.getModifiedTime());
			trackFile.getExtensionsToWrite().putAll(gpxFile.getExtensionsToRead());
			trackFile.getTracks().add(tracks.get(i));
			applyStyle(styles.get(i), trackFile);
			result.add(trackFile);
		}
		if (!gpxFile.getPointsList().isEmpty()) {
			gpxFile.getTracks().clear();
			result.add(gpxFile);
		}
		return result;
	}

	private void applyStyle(@Nonnull TrackStyle style, @Nonnull GpxFile gpxFile) {
		if (style.color == null) {
			return;
		}
		Map<String, String> extensions = gpxFile.getExtensionsToWrite();
		String ref = getRef(style);
		if (ref != null) {
			extensions.putIfAbsent("ref", ref);
		}
		boolean hasColor = hasFileColor(gpxFile)
				|| gpxFile.getTracks().stream().anyMatch(track -> track.getColor(0) != 0);
		if (style.replaceColor || !hasColor) {
			extensions.put("color", style.color);
			gpxFile.getTracks().forEach(track -> track.setColor(Algorithms.parseColor(style.color)));
		}
	}

	private static boolean isSplitByTracks(@Nonnull GpxFile gpxFile) {
		Set<String> names = new HashSet<>();
		for (Track track : gpxFile.getTracks()) {
			if (Algorithms.isEmpty(track.getName()) || !names.add(track.getName())) {
				return false;
			}
		}
		return names.size() > 1 && !gpxFile.getExtensionsToRead().containsKey(Amenity.ROUTE_ID)
				&& !gpxFile.getMetadata().getExtensionsToRead().containsKey(Amenity.ROUTE_ID);
	}

	private static boolean hasFileColor(@Nonnull GpxFile gpxFile) {
		Map<String, String> extensions = gpxFile.getExtensionsToRead();
		return extensions.containsKey("color") || extensions.containsKey("colour");
	}

	@Nullable
	private String getRef(@Nonnull TrackStyle style) {
		boolean numbered = style.prefix != null && !ambiguousPrefixes.contains(style.prefix)
				&& numbersByPrefix.get(style.prefix).size() > 1;
		return numbered ? style.number : null;
	}

	private void parseNumber(@Nonnull TrackStyle style, @Nonnull String name) {
		Matcher matcher = NUMBERED_NAME.matcher(name);
		if (name.length() > MAX_SHORT_NAME_LENGTH && matcher.find()) {
			style.prefix = matcher.group(1);
			style.number = matcher.group(2);
			if (!numbersByPrefix.computeIfAbsent(style.prefix, p -> new HashSet<>()).add(style.number)) {
				ambiguousPrefixes.add(style.prefix);
			}
		}
	}

	private boolean hasSameColorInAllTracks(@Nonnull GpxFile gpxFile) {
		if (hasFileColor(gpxFile)) {
			return false;
		}
		Set<Integer> colors = new HashSet<>();
		for (Track track : gpxFile.getTracks()) {
			colors.add(track.getColor(0));
		}
		return colors.size() == 1;
	}

	@Nonnull
	private String assignColor(@Nonnull Set<Long> cells) {
		int nearby = 0;
		for (long cell : cells) {
			for (int dx = -1; dx <= 1; dx++) {
				for (int dy = -1; dy <= 1; dy++) {
					nearby |= colorsByCell.getOrDefault(cell + (((long) dx) << 32) + dy, 0);
				}
			}
		}
		int best = 0;
		for (int i = 1; i < COLORS.length; i++) {
			boolean used = (nearby & (1 << i)) != 0;
			boolean bestUsed = (nearby & (1 << best)) != 0;
			if (used == bestUsed ? colorUsage[i] < colorUsage[best] : bestUsed) {
				best = i;
			}
		}
		colorUsage[best]++;
		for (long cell : cells) {
			colorsByCell.merge(cell, 1 << best, (a, b) -> a | b);
		}
		return COLORS[best];
	}

	@Nonnull
	private Set<Long> getCells(@Nonnull List<Track> tracks) {
		Set<Long> cells = new HashSet<>();
		for (Track track : tracks) {
			for (TrkSegment segment : track.getSegments()) {
				for (WptPt point : segment.getPoints()) {
					long x = (long) Math.floor((point.getLon() + 180) / CELL_DEGREES) + 1;
					long y = (long) Math.floor((point.getLat() + 90) / CELL_DEGREES) + 1;
					cells.add((x << 32) + y);
				}
			}
		}
		return cells;
	}
}
