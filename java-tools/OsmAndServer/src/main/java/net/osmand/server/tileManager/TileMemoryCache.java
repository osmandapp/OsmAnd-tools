package net.osmand.server.tileManager;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class TileMemoryCache<T extends TileCacheProvider> {
	// Default initial capacity (16) and load factor (0.75f).
	// Access order (true) lets trimCache() evict the least recently used (LRU) tiles first.
	private final Map<String, T> cacheMap = Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true));
	private final Map<String, Object> lockMap = new ConcurrentHashMap<>();

	private static final int MAX_RUNTIME_IMAGE_CACHE_SIZE = 80;
	private static final int MAX_RUNTIME_TILES_CACHE_SIZE = 10000;

	private final AtomicLong lastCleanupTime = new AtomicLong(0);
	private static final long CLEANUP_INTERVAL_MILLIS = 10000;

	public T getTile(String key, TileProvider<T> provider) {
		return cacheMap.computeIfAbsent(key, provider::createTile);
	}

	public void put(String key, T tile) {
		cacheMap.put(key, tile);
	}

	public T get(String key) {
		return cacheMap.get(key);
	}

	public void removeByPrefix(String prefix) {
		cacheMap.keySet().removeIf(k -> k.startsWith(prefix));
	}

	public Object getLock(String tileId) {
		return lockMap.computeIfAbsent(tileId, k -> new Object());
	}

	public void removeLock(String tileId) {
		lockMap.remove(tileId);
	}

	public void conditionalCleanupCache() {
		long currentTime = System.currentTimeMillis();
		long lastTime = lastCleanupTime.get();
		if (currentTime - lastTime >= CLEANUP_INTERVAL_MILLIS && lastCleanupTime.compareAndSet(lastTime, currentTime)) {
			trimCache(); // single-thread call due to atomic lastCleanupTime
		}
	}

	private void trimCache() {
		List<T> orderedCache;
		synchronized (cacheMap) {
			orderedCache = new ArrayList<>(cacheMap.values());
		}
		List<T> imageTiles = new ArrayList<>();
		for (T tile : orderedCache) {
			if (tile.getTile() != null) {
				imageTiles.add(tile);
			}
		}
		if (imageTiles.size() >= MAX_RUNTIME_IMAGE_CACHE_SIZE) {
			for (int i = 0; i < MAX_RUNTIME_IMAGE_CACHE_SIZE / 2; i++) {
				T tile = imageTiles.get(i);
				tile.setTile(null);
			}
		}
		if (cacheMap.size() >= MAX_RUNTIME_TILES_CACHE_SIZE) {
			Iterator<T> it = orderedCache.iterator();
			while (cacheMap.size() >= MAX_RUNTIME_TILES_CACHE_SIZE / 2 && it.hasNext()) {
				T tile = it.next();
				cacheMap.remove(tile.getTileId(), tile);
			}
		}
	}

	public interface TileProvider<T> {
		T createTile(String key);
	}
}
