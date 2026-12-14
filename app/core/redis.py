"""Redis clients, key names, Lua scripts and the lock helper (spec §8, §9)."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from functools import lru_cache

from redis.asyncio import BlockingConnectionPool, Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from app.config import get_settings


def _client(url: str) -> Redis:
    # No automatic retries: a script or INCRBY that timed out may have run, and must not run twice.
    pool = BlockingConnectionPool.from_url(
        url,
        decode_responses=True,
        # Generous enough that a burst queues here instead of failing with 503.
        socket_connect_timeout=2,
        socket_timeout=2,
        max_connections=100,
        timeout=2,
        retry=Retry(NoBackoff(), 0),
    )
    return Redis(connection_pool=pool)


@lru_cache
def get_redis() -> Redis:
    return _client(get_settings().redis_url)


@lru_cache
def get_cache_redis() -> Redis:
    """The catalog cache can be moved to its own instance by configuration (spec §9)."""
    settings = get_settings()
    if not settings.cache_redis_url or settings.cache_redis_url == settings.redis_url:
        return get_redis()
    return _client(settings.cache_redis_url)


async def close_redis() -> None:
    cache, main = get_cache_redis(), get_redis()
    await main.aclose(close_connection_pool=True)
    if cache is not main:
        await cache.aclose(close_connection_pool=True)
    get_redis.cache_clear()
    get_cache_redis.cache_clear()


# --- keys: the braces are literal (hash tags) ---

USERS_KNOWN = "users:known"
ACTIVE_IDS = "catalog:active_ids"
SET_SENTINEL = "-"  # Redis deletes an empty set, which must not look like a missing one
LOCK_STOCK_SYNC = "lock:stock-sync"
LOCK_CACHE_IDS = "lock:cache:ids"


def stock_key(pid: object) -> str:
    return f"stock:product:{{{pid}}}"


def buyers_key(pid: object) -> str:
    return f"buyers:product:{{{pid}}}"


def pause_key(pid: object) -> str:
    return f"pause:product:{{{pid}}}"


def sale_key(pid: object) -> str:
    return f"sale:product:{{{pid}}}"


def reserving_key(pid: object) -> str:
    return f"reserving:product:{{{pid}}}"


def price_key(pid: object) -> str:
    return f"price:product:{{{pid}}}"


def released_key(pid: object) -> str:
    return f"released:product:{{{pid}}}"


def cache_key(pid: object) -> str:
    return f"cache:product:{{{pid}}}"


def cache_lock_key(pid: object) -> str:
    return f"lock:cache:product:{{{pid}}}"


def order_key(order_id: object) -> str:
    return f"order:{{{order_id}}}"


async def redis_now() -> datetime:
    """The clock of the sale gate, also used for `server_time` (spec §9)."""
    seconds, micros = await get_redis().time()
    return datetime.fromtimestamp(seconds + micros / 1_000_000, tz=timezone.utc)


# --- Lua scripts ---

# returns {code, n}; see spec §8
RESERVE_LUA = """
if redis.call('EXISTS', KEYS[3]) == 1 then return {-1, 0} end
local stock = tonumber(redis.call('GET', KEYS[1]))
local sale  = tonumber(redis.call('GET', KEYS[4]))
local price = redis.call('GET', KEYS[6])
if stock == nil or sale == nil or not price then return {-1, 0} end
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local held = redis.call('HGET', KEYS[2], ARGV[1])
if held then
  if held == ARGV[2] then
    local ts = redis.call('ZSCORE', KEYS[5], ARGV[1])
    if ts then return {-3, now - tonumber(ts)} end
    return {-3, -1}
  end
  return {-2, 0}
end
if sale < 0 then return {-4, 0} end
if now < sale then return {-5, sale} end
if price ~= ARGV[3] then return {-6, price} end
if stock < 1 then return {0, 0} end
redis.call('DECR', KEYS[1])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('ZADD', KEYS[5], now, ARGV[1])
return {1, 0}
"""

CLAIM_LUA = """
local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
if redis.call('EXISTS', KEYS[3]) == 1 then return -1 end
local ts  = redis.call('ZSCORE', KEYS[2], ARGV[1])
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
if ts and now - tonumber(ts) < tonumber(ARGV[3]) then return 0 end
redis.call('ZADD', KEYS[2], now, ARGV[1])
return 1
"""

FREE_ORPHAN_LUA = """
local ts = redis.call('ZSCORE', KEYS[3], ARGV[1])
if not ts or tonumber(ts) ~= tonumber(ARGV[3]) then return 0 end
redis.call('ZREM', KEYS[3], ARGV[1])
if redis.call('HGET', KEYS[2], ARGV[1]) == ARGV[2] then redis.call('HDEL', KEYS[2], ARGV[1]) end
if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('INCR', KEYS[1]) end
return 1
"""

RELEASE_LUA = """
if ARGV[4] ~= '' then
  local fresh = redis.call('SADD', KEYS[3], ARGV[4])
  redis.call('EXPIRE', KEYS[3], 90000)
  if fresh == 0 then
    return 0
  end
elseif redis.call('ZREM', KEYS[4], ARGV[1]) == 0 then
  return 0
end
if ARGV[3] ~= 'buyer' and redis.call('EXISTS', KEYS[1]) == 1 then
  redis.call('INCR', KEYS[1])
end
if ARGV[3] ~= 'stock' and redis.call('HGET', KEYS[2], ARGV[1]) == ARGV[2] then
  redis.call('HDEL', KEYS[2], ARGV[1])
end
return 1
"""

# The user turned out to hold another order: the buyer entry takes that order's key.
REPOINT_BUYER_LUA = """
if redis.call('HGET', KEYS[1], ARGV[1]) == ARGV[2] then
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
end
return 1
"""

# KEYS: pause, stock, sale, price, buyers, released, reserving
# ARGV: quantity, gate, price, number of buyers, then user/key pairs, then released order ids
REBUILD_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('SET', KEYS[2], ARGV[1])
redis.call('SET', KEYS[3], ARGV[2])
redis.call('SET', KEYS[4], ARGV[3])
redis.call('DEL', KEYS[5], KEYS[6], KEYS[7])
local buyers = tonumber(ARGV[4])
for i = 1, buyers do
  redis.call('HSET', KEYS[5], ARGV[3 + 2 * i], ARGV[4 + 2 * i])
end
for i = 5 + 2 * buyers, #ARGV do
  redis.call('SADD', KEYS[6], ARGV[i])
end
redis.call('EXPIRE', KEYS[6], 90000)
redis.call('DEL', KEYS[1])
return 1
"""

INCRBY_IF_EXISTS_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then return redis.call('INCRBY', KEYS[1], ARGV[1]) end
return false
"""

# Adding to a set that does not exist would create a partial one, which reads as "not a member".
SADD_IF_EXISTS_LUA = """
if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('SADD', KEYS[1], unpack(ARGV)) end
return 1
"""

UNLOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""


async def run_script(
    script: str, keys: Sequence[str], args: Sequence[object] = (), client: Redis | None = None
):
    client = client or get_redis()
    return await client.register_script(script)(keys=list(keys), args=list(args))


@asynccontextmanager
async def redis_lock(
    key: str, ttl_ms: int, wait_s: float = 0, client: Redis | None = None
) -> AsyncIterator[bool]:
    """`SET NX PX` with a random token. Yields False if the lock stayed busy for `wait_s`."""
    client = client or get_redis()
    token = uuid.uuid4().hex
    deadline = asyncio.get_running_loop().time() + wait_s
    while not (acquired := bool(await client.set(key, token, nx=True, px=ttl_ms))):
        if asyncio.get_running_loop().time() >= deadline:
            break
        await asyncio.sleep(0.05)
    try:
        yield acquired
    finally:
        if acquired:
            await run_script(UNLOCK_LUA, [key], [token], client)
