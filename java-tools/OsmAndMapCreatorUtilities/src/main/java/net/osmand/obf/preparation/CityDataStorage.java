package net.osmand.obf.preparation;

import net.osmand.data.Boundary;
import net.osmand.data.City;
import net.osmand.data.DataTileManager;
import net.osmand.data.LatLon;
import net.osmand.data.QuadRect;
import net.osmand.osm.edit.Entity;
import net.osmand.util.MapUtils;

import java.util.*;

/**
 * CityDataStorage stores all type of CityType except CityType.POSTCODE.
 * CityType.BOUNDARY - are stored as notAssignedBoundariesю
 * 
 * Take into account that not all objects will have streets, for example
 * DISTRICT, BOROUGH are not storedAsSeparateAdminEntity so here they are used
 * to have proper boundaries
 */
public class CityDataStorage {

	public Map<City, Boundary> cityBoundaries = new HashMap<>();
	public Map<City, int[]> cityExtBoundaries = new HashMap<>();
	public Map<Boundary, List<City>> boundaryToContainingCities = new HashMap<Boundary, List<City>>();
	private static final double CITY_VILLAGE_DIST = 30000;
	private DataTileManager<City> cityVillageManager = new DataTileManager<City>(13);
	private static final double CITY_DIST = 70000;
	private DataTileManager<City> cityManager = new DataTileManager<City>(10);
	private Map<Entity.EntityId, City> cities = new LinkedHashMap<Entity.EntityId, City>();
	private List<Boundary> notAssignedBoundaries = new ArrayList<Boundary>();
	private Map<Boundary, List<Boundary>> innerBoundaries = new HashMap<>();
	private Map<Boundary, LatLon> boundaryCenters = new HashMap<>();

	public List<City> getClosestObjects(double latitude, double longitude) {
		List<City> result = new ArrayList<>();
		result = cityManager.getClosestObjects(latitude, longitude, CITY_DIST);
		for (City c : cityVillageManager.getClosestObjects(latitude, longitude, CITY_VILLAGE_DIST)) {
			result.add(c);
		}
		return result;
	}

	public void registerObject(double latitude, double longitude, City city, Entity e) {
		if (city.getType() == City.CityType.CITY || city.getType() == City.CityType.TOWN) {
			cityManager.registerObject(latitude, longitude, city);
		} else {
			cityVillageManager.registerObject(latitude, longitude, city);
		}
		cities.put(Entity.EntityId.valueOf(e), city);
	}
	
	public City getRegisteredCity(Entity e) {
		return cities.get(Entity.EntityId.valueOf(e));
	}

	public Boundary getBoundaryByCity(City c) {
		return cityBoundaries.get(c);
	}

	public void setCityBoundary(City c, Boundary b) {
		cityBoundaries.put(c, b);
	}

	public boolean isCityHasBoundary(City c) {
		return cityBoundaries.containsKey(c);
	}

	public List<City> getCityListByBoundary(Boundary b) {
		if (boundaryToContainingCities.containsKey(b)) {
			return boundaryToContainingCities.get(b);
		}
		return null;
	}

	public void attachAllCitiesToBoundary(Boundary boundary) {
		List<City> list = new ArrayList<City>(1);
		for (City c : cities.values()) {
			if (boundary.containsPoint(c.getLocation())) {
				list.add(c);
			}
		}
		if (list.size() > 0) {
			boundaryToContainingCities.put(boundary, list);
		}
	}

	public List<Boundary> getNotAssignedBoundaries() {
		return notAssignedBoundaries;
	}

	public Boundary getSmallestInnerBoundary(Boundary parent, LatLon location) {
		if (parent == null || !parent.hasAdminLevel()) {
			return null;
		}
		Boundary smallest = null;
		for (Boundary b : innerBoundaries.computeIfAbsent(parent, this::findInnerBoundaries)) {
			if ((smallest == null || b.getAdminLevel() > smallest.getAdminLevel()) && b.containsPoint(location)) {
				smallest = b;
			}
		}
		return smallest;
	}

	private List<Boundary> findInnerBoundaries(Boundary parent) {
		List<Boundary> inner = new ArrayList<>();
		for (Boundary b : notAssignedBoundaries) {
			if (b.getAdminLevel() > parent.getAdminLevel()) {
				LatLon center = boundaryCenters.computeIfAbsent(b, Boundary::getCenterPoint);
				if (center != null && parent.containsPoint(center)) {
					inner.add(b);
				}
			}
		}
		return inner;
	}

	public void addNotAssignedBoundary(Boundary boundary) {
		notAssignedBoundaries.add(boundary);
	}

	public void removeNotAssignedBoundary(Boundary boundary) {
		notAssignedBoundaries.remove(boundary);
	}

	public Collection<City> getAllCities() {
		return cities.values();
	}

	public int citiesSize() {
		return cities.size();
	}

	public void assignBbox(City c) {
		int[] bbox31 = cityExtBoundaries.get(c);
		if (bbox31 != null && c.getBbox31() == null) {
//			double d = MapUtils.getDistance(MapUtils.get31LatitudeY(bbox31[1]), MapUtils.get31LongitudeX(bbox31[0]),
//					MapUtils.get31LatitudeY(bbox31[3]),MapUtils.get31LongitudeX(bbox31[2]));
//			if(d < 10000 || cityBoundaries.containsKey(c)) {
			// assign to all bbox for now
			c.setBbox31(bbox31);
			return;
//			}
		}
		Boundary b = cityBoundaries.get(c);
		if (c.getBbox31() == null && b != null) {
			assignBbox(c, b);
		}
	}

	public void assignBbox(City c, Boundary b) {
		QuadRect bbox = b.getMultipolygon().getLatLonBbox();
		c.setBbox31(bbox);
	}

	public void extendBbox(City city) {
		cityExtBoundaries.put(city, city.getBbox31());
	}
}
