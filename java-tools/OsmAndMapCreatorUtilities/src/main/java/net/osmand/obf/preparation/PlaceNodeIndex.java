package net.osmand.obf.preparation;

import java.text.Normalizer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import net.osmand.data.Multipolygon;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.OSMSettings.OSMTagKey;

/**
 * Index of named place nodes, filled while the OSM file is read and before relations are processed
 * (extractOsmToNodesDB). It lets a relation label point be skipped when a place node with the same
 * name is already inside the relation polygon (e.g. an Irish townland and its GNS node).
 */
class PlaceNodeIndex {

    private final Map<String, List<PlaceNode>> placeNodes = new HashMap<>();

    static class PlaceNode {
        final double latitude;
        final double longitude;

        PlaceNode(double latitude, double longitude) {
            this.latitude = latitude;
            this.longitude = longitude;
        }
    }

    public void register(Node n) {
        if (n.getTag(OSMTagKey.PLACE) == null) {
            return;
        }
        String name = normalizeName(n.getTag(OSMTagKey.NAME));
        String nameEn = normalizeName(n.getTag(OSMTagKey.NAME_EN));
        if (name == null && nameEn == null) {
            return;
        }
        PlaceNode placeNode = new PlaceNode(n.getLatitude(), n.getLongitude());
        add(name, placeNode);
        if (nameEn != null && !nameEn.equals(name)) {
            add(nameEn, placeNode);
        }
    }

    private void add(String name, PlaceNode placeNode) {
        if (name != null) {
            placeNodes.computeIfAbsent(name, k -> new ArrayList<>(1)).add(placeNode);
        }
    }

    /**
     * @return true when a place node with the same name as the relation lies inside one of the polygons
     */
    public boolean hasSameNameInside(List<Multipolygon> polygons, Map<String, String> relationTags) {
        if (polygons.isEmpty()) {
            return false;
        }
        String name = normalizeName(relationTags.get(OSMTagKey.NAME.getValue()));
        String nameEn = normalizeName(relationTags.get(OSMTagKey.NAME_EN.getValue()));
        if (name == null && nameEn == null) {
            return false;
        }
        if (hasSameNameInside(polygons, name)) {
            return true;
        }
        return nameEn != null && !nameEn.equals(name) && hasSameNameInside(polygons, nameEn);
    }

    private boolean hasSameNameInside(List<Multipolygon> polygons, String name) {
        List<PlaceNode> candidates = name == null ? null : placeNodes.get(name);
        if (candidates == null) {
            return false;
        }
        for (PlaceNode p : candidates) {
            for (Multipolygon polygon : polygons) {
                if (polygon.containsPoint(p.latitude, p.longitude)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static String normalizeName(String name) {
        if (name == null) {
            return null;
        }
        String normalized = Normalizer.normalize(name, Normalizer.Form.NFC).trim().toLowerCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }
}
