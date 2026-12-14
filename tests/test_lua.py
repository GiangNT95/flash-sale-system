"""The scripts on their own (spec §11)."""

import uuid

from app.core import redis as r


def keys(pid):
    return {
        "stock": r.stock_key(pid),
        "buyers": r.buyers_key(pid),
        "pause": r.pause_key(pid),
        "sale": r.sale_key(pid),
        "reserving": r.reserving_key(pid),
        "price": r.price_key(pid),
        "released": r.released_key(pid),
    }


async def reserve(k, user, key="k", price="10.00"):
    order = ("stock", "buyers", "pause", "sale", "reserving", "price")
    return await r.run_script(r.RESERVE_LUA, [k[n] for n in order], [user, key, price])


async def release(k, user, mode="both", order_id="", key="k"):
    order = ("stock", "buyers", "released", "reserving")
    return await r.run_script(r.RELEASE_LUA, [k[n] for n in order], [user, key, mode, order_id])


async def load(stock=1, sale=0, price="10.00"):
    k = keys(uuid.uuid4())
    await r.get_redis().mset({k["stock"]: stock, k["sale"]: sale, k["price"]: price})
    return k


async def test_reserve_codes(db_client):
    k = await load()
    assert await reserve(k, "a", price="9.00") == [-6, "10.00"]
    assert await reserve(k, "a") == [1, 0]
    code, age = await reserve(k, "a")
    assert code == -3 and age >= 0
    assert await reserve(k, "a", key="other") == [-2, 0]
    assert await reserve(k, "b") == [0, 0]
    assert await r.get_redis().get(k["stock"]) == "0"

    assert (await reserve(await load(sale=-1), "a"))[0] == -4
    future = 4_000_000_000_000
    assert await reserve(await load(sale=future), "a") == [-5, future]
    for name in ("stock", "sale", "price"):
        k = await load()
        await r.get_redis().delete(k[name])
        assert (await reserve(k, "a"))[0] == -1
    k = await load()
    await r.get_redis().set(k["pause"], "1")
    assert (await reserve(k, "a"))[0] == -1


async def test_release_runs_once(db_client):
    k = await load()
    await reserve(k, "a")
    assert await release(k, "a") == 1
    assert await release(k, "a") == 0  # no `reserving` record left
    assert (await r.get_redis().get(k["stock"]), await r.get_redis().hlen(k["buyers"])) == ("1", 0)

    assert await release(k, "a", order_id="o1") == 1
    assert await release(k, "a", order_id="o1") == 0
    assert 0 < await r.get_redis().ttl(k["released"]) <= 90000


async def test_release_never_recreates_a_counter_or_drops_another_key(db_client):
    k = await load()
    await reserve(k, "a")
    await r.get_redis().delete(k["stock"])
    assert await release(k, "a", key="not-mine") == 1
    assert await r.get_redis().exists(k["stock"]) == 0
    assert await r.get_redis().hget(k["buyers"], "a") == "k"


async def test_claim_and_free_orphan(db_client):
    k = await load()
    await reserve(k, "a")
    claim = [k["buyers"], k["reserving"], k["pause"]]
    assert await r.run_script(r.CLAIM_LUA, claim, ["a", "k", 5000]) == 0  # too young
    await r.get_redis().zadd(k["reserving"], {"a": 1})
    assert await r.run_script(r.CLAIM_LUA, claim, ["a", "k", 5000]) == 1
    assert await r.run_script(r.CLAIM_LUA, claim, ["a", "k", 5000]) == 0

    free = [k["stock"], k["buyers"], k["reserving"]]
    assert await r.run_script(r.FREE_ORPHAN_LUA, free, ["a", "k", 1]) == 0  # stale timestamp
    seen = int(await r.get_redis().zscore(k["reserving"], "a"))
    assert await r.run_script(r.FREE_ORPHAN_LUA, free, ["a", "k", seen]) == 1
    assert (await r.get_redis().get(k["stock"]), await r.get_redis().hlen(k["buyers"])) == ("1", 0)


async def test_lock(db_client):
    async with r.redis_lock("lock:test", 1000) as first:
        async with r.redis_lock("lock:test", 1000, wait_s=0.1) as second:
            assert first and not second
    async with r.redis_lock("lock:test", 1000) as third:
        assert third
        await r.get_redis().set("lock:test", "someone-else")
    assert await r.get_redis().get("lock:test") == "someone-else"
