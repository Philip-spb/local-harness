from cache import LRUCache

cache = LRUCache(1)
cache.put("x", 1)
cache.put("y", 2)
assert cache.get("x") is None
assert cache.get("y") == 2
