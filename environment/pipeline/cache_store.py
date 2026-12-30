"""Live cache store for velocity counts using redis.

The store connects only when REDIS_HOST is set. Without that
variable every call uses a small in memory mapping for local
unit runs and touches no network. A live client is always
closed in a finally block, and each key is written once.
"""
import os

_MEMORY = {}


def live_cache_config():
    host = os.environ.get("REDIS_HOST")
    if not host:
        return None
    return {
        "host": host,
        "port": int(os.environ.get("REDIS_PORT", "6379")),
        "db": int(os.environ.get("REDIS_DB", "0")),
    }


def cache_client(config=None):
    cfg = config if config is not None else live_cache_config()
    if cfg is None:
        return None
    import redis
    return redis.Redis(host=cfg["host"], port=cfg["port"], db=cfg["db"],
                       socket_timeout=5, decode_responses=True)


def cache_health(config=None):
    client = cache_client(config)
    if client is None:
        return False
    try:
        return bool(client.ping())
    except Exception:
        return False
    finally:
        client.close()


def cache_velocity(counts, ttl=3600, prefix="velocity:device:", config=None):
    client = cache_client(config)
    if client is None:
        for key, value in counts.items():
            _MEMORY[prefix + str(key)] = value
        return {"live": False, "cached": len(counts)}
    try:
        client.ping()
        for key, value in counts.items():
            client.setex(prefix + str(key), ttl, str(value))
        client.sadd("velocity:devices", *[str(k) for k in counts]) if counts else None
        return {"live": True, "cached": len(counts)}
    finally:
        client.close()


def get_cached_velocity(key, prefix="velocity:device:", config=None):
    client = cache_client(config)
    if client is None:
        return _MEMORY.get(prefix + str(key))
    try:
        value = client.get(prefix + str(key))
        return int(value) if value is not None else None
    finally:
        client.close()


def cache_stats(config=None):
    client = cache_client(config)
    if client is None:
        return {"live": False, "total_commands_processed": 0}
    try:
        info = client.info("stats")
        return {"live": True,
                "total_commands_processed": int(info.get("total_commands_processed", 0))}
    finally:
        client.close()
