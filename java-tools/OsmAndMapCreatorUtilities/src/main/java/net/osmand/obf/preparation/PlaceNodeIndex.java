package net.osmand.obf.preparation;

import java.text.Normalizer;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import net.osmand.data.DataTileManager;
import net.osmand.data.Multipolygon;
import net.osmand.data.QuadRect;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.OSMSettings.OSMTagKey;

/**
 * Index of named place nodes, filled while the OSM file is read and before relations are processed
 * (extractOsmToNodesDB). It lets a relation label point be skipped when a place node with the same
 * name is already inside the relation polygon (e.g. an Irish townland and its GNS node).
 */
class PlaceNodeIndex {

    // A z13 tile is a few kilometers wide, so the candidate query of a townland stays small,
    // while a node and the relation label it duplicates may be a few kilometers apart
    private static final int ZOOM = 13;

    private final DataTileManager<PlaceNode> placeNodes = new DataTileManager<>(ZOOM);

    static class PlaceNode {
        final double latitude;
        final double longitude;
        final String name;
        final String nameEn;

        PlaceNode(double latitude, double longitude, String name, String nameEn) {
            this.latitude = latitude;
            this.longitude = longitude;
            this.name = name;
            this.nameEn = nameEn;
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
        placeNodes.registerObject(n.getLatitude(), n.getLongitude(),
                new PlaceNode(n.getLatitude(), n.getLongitude(), name, nameEn));
    }

    /**
     * @return true when a place node with the same name as the relation lies inside one of the polygons
     */
    public boolean hasSameNameInside(List<Multipolygon> polygons, Map<String, String> relationTags) {
        String name = normalizeName(relationTags.get(OSMTagKey.NAME.getValue()));
        String nameEn = normalizeName(relationTags.get(OSMTagKey.NAME_EN.getValue()));
        if (name == null && nameEn == null) {
            return false;
        }
        QuadRect bbox = new QuadRect();
        boolean hasPolygon = false;
        for (Multipolygon polygon : polygons) {
            QuadRect b = polygon.getLatLonBbox();
            if (!b.hasInitialState()) {
                bbox.expand(b.left, b.top, b.right, b.bottom);
                hasPolygon = true;
            }
        }
        if (!hasPolygon) {
            return false;
        }
        List<PlaceNode> candidates = placeNodes.getObjects(bbox.top, bbox.left, bbox.bottom, bbox.right);
        for (PlaceNode p : candidates) {
            if (!sameName(p, name, nameEn)) {
                continue;
            }
            for (Multipolygon polygon : polygons) {
                if (polygon.containsPoint(p.latitude, p.longitude)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean sameName(PlaceNode node, String name, String nameEn) {
        return name != null && (name.equals(node.name) || name.equals(node.nameEn))
                || nameEn != null && (nameEn.equals(node.name) || nameEn.equals(node.nameEn));
    }

    private static String normalizeName(String name) {
        if (name == null) {
            return null;
        }
        String normalized = Normalizer.normalize(name, Normalizer.Form.NFC).trim().toLowerCase(Locale.ROOT);
        return normalized.isEmpty() ? null : normalized;
    }
}
