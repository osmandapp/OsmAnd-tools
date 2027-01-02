package net.osmand.obf.preparation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.apache.commons.logging.Log;

import com.vividsolutions.jts.geom.Coordinate;
import com.vividsolutions.jts.geom.Envelope;
import com.vividsolutions.jts.geom.Geometry;
import com.vividsolutions.jts.geom.GeometryFactory;
import com.vividsolutions.jts.geom.LineString;
import com.vividsolutions.jts.geom.LinearRing;
import com.vividsolutions.jts.geom.Point;
import com.vividsolutions.jts.geom.Polygon;
import com.vividsolutions.jts.index.strtree.STRtree;
import com.vividsolutions.jts.operation.union.CascadedPolygonUnion;
import com.vividsolutions.jts.simplify.TopologyPreservingSimplifier;

import gnu.trove.map.hash.TLongObjectHashMap;
import gnu.trove.set.hash.TLongHashSet;
import net.osmand.PlatformUtil;
import net.osmand.binary.BinaryMapDataObject;
import net.osmand.binary.BinaryMapIndexReader.MapIndex;
import net.osmand.binary.BinaryMapIndexReader.TagValuePair;

public class MapPolygonMerger {

	private static final Log LOG = PlatformUtil.getLog(MapPolygonMerger.class);

	public static final Set<String> DEFAULT_TYPES = Set.of(
			"landuse=forest", "natural=wood", "landuse=meadow", "landuse=farmland", "landuse=grass",
			"landuse=orchard", "landuse=vineyard", "natural=grassland", "natural=scrub", "natural=heath",
			"natural=fell", "natural=bare_rock", "natural=scree", "natural=water", "landuse=reservoir");

	private static final Set<String> WATER_TYPES = Set.of("natural=water", "landuse=reservoir");
	private static final Set<String> KEEP_SEPARATE_TAGS = Set.of("layer", "tunnel", "covered", "location",
			"intermittent", "seasonal", "abandoned", "wood:damage");

	public static final double DEFAULT_TOLERANCE = 0.5;

	private static final double MAX_GAP = 0.5;
	private static final double MIN_AREA = 4;
	private static final double MIN_PIECE_AREA = 1;
	private static final double MIN_NAMED_AREA = 200;
	private static final double MIN_WATER_WIDTH = 0.5;
	private static final double CELL_SIZE = 512;
	private static final double CELL_MARGIN = 8;
	private static final double CELL_OVERLAP = 0.25;

	private final GeometryFactory factory = new GeometryFactory();
	private final MapIndex mapIndex;
	private final Set<String> types;
	private final double tolerance;
	private final TLongHashSet mergedSources = new TLongHashSet();
	private final TLongHashSet mergedResults = new TLongHashSet();

	private static class Source {
		BinaryMapDataObject object;
		Geometry geometry;
		int group;
		boolean separate;
	}

	private record MergedGroup(List<Source> sources, List<Polygon> polygons) {
	}

	public MapPolygonMerger(MapIndex mapIndex, Set<String> types, double tolerance) {
		this.mapIndex = mapIndex;
		this.types = types;
		this.tolerance = tolerance;
	}

	public boolean isMergedType(TagValuePair type) {
		return types.contains(typeName(type));
	}

	public void mergeLevel(Collection<BinaryMapDataObject> detailed, TLongObjectHashMap<BinaryMapDataObject> target, int maxZoom) {
		double pixel = 1L << (31 - maxZoom - 8);
		Map<String, int[]> before = countPoints(target);
		Map<String, List<Source>> sources = new TreeMap<>();
		detailed.parallelStream().map(o -> createSource(o, pixel)).filter(s -> s != null).sequential()
				.filter(s -> before.containsKey(typeName(s.object)))
				.forEach(s -> sources.computeIfAbsent(typeName(s.object), k -> new ArrayList<>()).add(s));
		List<MergedGroup> groups = new ArrayList<>();
		for (List<Source> list : sources.values()) {
			groups.addAll(group(list).parallelStream().filter(this::isChanged)
					.map(g -> new MergedGroup(g, merge(g))).filter(g -> g.polygons != null).toList());
		}
		for (MergedGroup group : groups) {
			group.sources.forEach(s -> mergedSources.add(s.object.getId()));
		}
		target.retainEntries((id, object) -> !mergedSources.contains(id));
		for (MergedGroup group : groups) {
			addMerged(group, target, pixel);
		}
		Map<String, int[]> after = countPoints(target);
		before.forEach((type, b) -> {
			int[] a = after.getOrDefault(type, new int[2]);
			LOG.info(String.format("Merge polygons z%d %s: polygons %d -> %d, points %d -> %d", maxZoom, type,
					b[0], a[0], b[1], a[1]));
		});
	}

	private Map<String, int[]> countPoints(TLongObjectHashMap<BinaryMapDataObject> objects) {
		Map<String, int[]> result = new TreeMap<>();
		for (BinaryMapDataObject o : objects.valueCollection()) {
			if (o.getTypes().length == 1 && types.contains(typeName(o))) {
				int[] count = result.computeIfAbsent(typeName(o), k -> new int[2]);
				count[0]++;
				count[1] += o.getPointsLength();
				if (o.getPolygonInnerCoordinates() != null) {
					for (int[] ring : o.getPolygonInnerCoordinates()) {
						count[1] += ring.length / 2;
					}
				}
			}
		}
		return result;
	}

	private String typeName(BinaryMapDataObject object) {
		return typeName(mapIndex.decodeType(object.getTypes()[0]));
	}

	private String typeName(TagValuePair type) {
		return type.tag + "=" + type.value;
	}

	private Source createSource(BinaryMapDataObject object, double pixel) {
		if (object.getTypes().length != 1 || !object.isArea() && !object.isCycle() || !types.contains(typeName(object))) {
			return null;
		}
		int[] additional = object.getAdditionalTypes();
		for (int i = 0; additional != null && i < additional.length; i++) {
			if (KEEP_SEPARATE_TAGS.contains(mapIndex.decodeType(additional[i]).tag)) {
				return null;
			}
		}
		Geometry geometry = toGeometry(object, pixel);
		if (geometry == null) {
			return null;
		}
		Source source = new Source();
		source.object = object;
		source.geometry = geometry;
		source.separate = hasNames(object) && geometry.getArea() >= MIN_NAMED_AREA;
		if (WATER_TYPES.contains(typeName(object)) && 2 * geometry.getArea() / geometry.getLength() < MIN_WATER_WIDTH) {
			if (!mergedResults.contains(object.getId())) {
				return null;
			}
			source.separate = true;
		}
		return source;
	}

	private boolean hasNames(BinaryMapDataObject object) {
		return object.getObjectNames() != null && !object.getObjectNames().isEmpty();
	}

	private Collection<List<Source>> group(List<Source> list) {
		STRtree tree = new STRtree();
		for (int i = 0; i < list.size(); i++) {
			list.get(i).group = i;
			if (!list.get(i).separate) {
				tree.insert(list.get(i).geometry.getEnvelopeInternal(), i);
			}
		}
		for (int i = 0; i < list.size(); i++) {
			Source source = list.get(i);
			if (source.separate) {
				continue;
			}
			Envelope envelope = new Envelope(source.geometry.getEnvelopeInternal());
			envelope.expandBy(MAX_GAP);
			for (Object o : tree.query(envelope)) {
				int j = (Integer) o;
				if (j > i && root(list, i) != root(list, j)
						&& source.geometry.isWithinDistance(list.get(j).geometry, MAX_GAP)) {
					list.get(root(list, j)).group = root(list, i);
				}
			}
		}
		Map<Integer, List<Source>> groups = new LinkedHashMap<>();
		for (int i = 0; i < list.size(); i++) {
			groups.computeIfAbsent(root(list, i), k -> new ArrayList<>()).add(list.get(i));
		}
		return groups.values();
	}

	private int root(List<Source> list, int i) {
		while (list.get(i).group != i) {
			list.get(i).group = list.get(list.get(i).group).group;
			i = list.get(i).group;
		}
		return i;
	}

	private boolean isChanged(List<Source> group) {
		BinaryMapDataObject first = group.get(0).object;
		return group.size() > 1 || mergedResults.contains(first.getId())
				|| first.getPolygonInnerCoordinates() != null && first.getPolygonInnerCoordinates().length > 0;
	}

	private List<Polygon> merge(List<Source> group) {
		try {
			Envelope envelope = new Envelope();
			STRtree tree = new STRtree();
			for (Source source : group) {
				envelope.expandToInclude(source.geometry.getEnvelopeInternal());
				tree.insert(source.geometry.getEnvelopeInternal(), source.geometry);
			}
			List<Polygon> result = new ArrayList<>();
			if (envelope.getWidth() <= CELL_SIZE && envelope.getHeight() <= CELL_SIZE) {
				result.addAll(mergeCell(group.stream().map(s -> s.geometry).toList()));
			} else {
				tree.build();
				for (double x = Math.floor(envelope.getMinX() / CELL_SIZE) * CELL_SIZE; x < envelope.getMaxX(); x += CELL_SIZE) {
					for (double y = Math.floor(envelope.getMinY() / CELL_SIZE) * CELL_SIZE; y < envelope.getMaxY(); y += CELL_SIZE) {
						Envelope cell = new Envelope(x, x + CELL_SIZE, y, y + CELL_SIZE);
						result.addAll(clip(mergeCell(clip(tree, cell)), cell));
					}
				}
			}
			result.sort((a, b) -> Double.compare(b.getArea(), a.getArea()));
			return result;
		} catch (RuntimeException e) {
			LOG.warn("Keep " + group.size() + " polygons as is, the first one is " + group.get(0).object.getId(), e);
			return null;
		}
	}

	private List<Geometry> clip(STRtree tree, Envelope cell) {
		Envelope expanded = new Envelope(cell);
		expanded.expandBy(CELL_MARGIN);
		Geometry bounds = factory.toGeometry(expanded);
		List<Geometry> result = new ArrayList<>();
		for (Object o : tree.query(expanded)) {
			Geometry geometry = (Geometry) o;
			result.add(expanded.contains(geometry.getEnvelopeInternal()) ? geometry : geometry.intersection(bounds));
		}
		return result;
	}

	private List<Polygon> clip(List<Polygon> polygons, Envelope cell) {
		Envelope expanded = new Envelope(cell);
		expanded.expandBy(CELL_OVERLAP + tolerance);
		Geometry bounds = factory.toGeometry(expanded);
		List<Polygon> result = new ArrayList<>();
		for (Polygon polygon : polygons) {
			if (expanded.contains(polygon.getEnvelopeInternal())) {
				result.add(polygon);
			} else if (bounds.intersects(polygon)) {
				for (Polygon piece : polygons(bounds.intersection(polygon))) {
					if (piece.getArea() >= MIN_PIECE_AREA) {
						result.add(piece);
					}
				}
			}
		}
		return result;
	}

	private List<Polygon> mergeCell(List<Geometry> geometries) {
		List<Geometry> buffered = new ArrayList<>();
		for (Geometry geometry : geometries) {
			if (!geometry.isEmpty()) {
				buffered.add(geometry.buffer(MAX_GAP / 2, 2));
			}
		}
		if (buffered.isEmpty()) {
			return List.of();
		}
		Geometry union = CascadedPolygonUnion.union(buffered).buffer(-MAX_GAP / 2, 2);
		List<Polygon> result = new ArrayList<>();
		for (Polygon polygon : polygons(TopologyPreservingSimplifier.simplify(union, tolerance))) {
			Polygon filled = removeSmallHoles(polygon);
			if (filled.getArea() >= MIN_AREA) {
				result.add(filled);
			}
		}
		return result;
	}

	private Polygon removeSmallHoles(Polygon polygon) {
		List<LinearRing> holes = new ArrayList<>();
		for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
			LinearRing hole = (LinearRing) polygon.getInteriorRingN(i);
			if (factory.createPolygon(hole).getArea() >= MIN_AREA) {
				holes.add(hole);
			}
		}
		return factory.createPolygon((LinearRing) polygon.getExteriorRing(), holes.toArray(new LinearRing[0]));
	}

	private void addMerged(MergedGroup group, TLongObjectHashMap<BinaryMapDataObject> target, double pixel) {
		boolean single = group.sources.size() == 1;
		for (int i = 0; i < group.polygons.size(); i++) {
			Polygon polygon = group.polygons.get(i);
			BinaryMapDataObject original = group.sources.get(i % group.sources.size()).object;
			long id = original.getId();
			while (target.containsKey(id)) {
				id += 2;
			}
			int[][] inner = new int[polygon.getNumInteriorRing()][];
			for (int j = 0; j < inner.length; j++) {
				inner[j] = toCoordinates(polygon.getInteriorRingN(j), pixel);
			}
			boolean keepLabel = single && i == 0;
			Point label = polygon.getInteriorPoint();
			BinaryMapDataObject merged = new BinaryMapDataObject(id, toCoordinates(polygon.getExteriorRing(), pixel), inner,
					original.getObjectType(), true, original.getTypes(), single ? original.getAdditionalTypes() : null,
					keepLabel ? original.getLabelX() : (int) (label.getX() * pixel),
					keepLabel ? original.getLabelY() : (int) (label.getY() * pixel));
			if (keepLabel && hasNames(original)) {
				original.getOrderedObjectNames().forEach(merged::putObjectName);
			}
			target.put(id, merged);
			mergedResults.add(id);
		}
	}

	private List<Polygon> polygons(Geometry geometry) {
		List<Polygon> result = new ArrayList<>();
		for (int i = 0; i < geometry.getNumGeometries(); i++) {
			if (geometry.getGeometryN(i) instanceof Polygon p && !p.isEmpty()) {
				result.add(p);
			}
		}
		return result;
	}

	private Geometry toGeometry(BinaryMapDataObject object, double pixel) {
		try {
			int[] outer = new int[object.getPointsLength() * 2];
			for (int i = 0; i < object.getPointsLength(); i++) {
				outer[2 * i] = object.getPoint31XTile(i);
				outer[2 * i + 1] = object.getPoint31YTile(i);
			}
			Geometry geometry = toPolygon(outer, pixel);
			if (geometry != null && object.getPolygonInnerCoordinates() != null) {
				for (int[] ring : object.getPolygonInnerCoordinates()) {
					Geometry hole = toPolygon(ring, pixel);
					if (hole != null) {
						geometry = geometry.difference(hole);
					}
				}
			}
			return geometry == null || polygons(geometry).isEmpty() ? null : factory.buildGeometry(polygons(geometry));
		} catch (RuntimeException e) {
			LOG.warn("Keep broken polygon " + object.getId() + " as is", e);
			return null;
		}
	}

	private Geometry toPolygon(int[] points, double pixel) {
		List<Coordinate> ring = new ArrayList<>();
		for (int i = 0; i < points.length; i += 2) {
			ring.add(new Coordinate(points[i] / pixel, points[i + 1] / pixel));
		}
		if (ring.size() < 3) {
			return null;
		}
		if (!ring.get(0).equals2D(ring.get(ring.size() - 1))) {
			ring.add(new Coordinate(ring.get(0)));
		}
		return ring.size() < 4 ? null : factory.createPolygon(ring.toArray(new Coordinate[0])).buffer(0);
	}

	private int[] toCoordinates(LineString ring, double pixel) {
		return Arrays.stream(ring.getCoordinates())
				.flatMapToInt(c -> Arrays.stream(new int[] {(int) Math.round(c.x * pixel), (int) Math.round(c.y * pixel)}))
				.toArray();
	}
}
