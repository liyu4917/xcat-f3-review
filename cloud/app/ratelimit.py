"""基于 Redis 的接口限流：防暴力破解、防刷接口"""

import redis.asyncio as aioredis
from fastapi import HTTPException, Request

from .config import settings

_redis = aioredis.from_url(settings.REDIS_URL, decode_responses=True)


def get_redis():
    """共享的 Redis 连接（验证码等场景复用）"""
    return _redis


def limit(name: str, max_times: int, window_sec: int):
    """生成一个限流依赖：name 接口标识，window_sec 秒内最多 max_times 次"""

    async def _check(request: Request):
        ip = request.client.host if request.client else "unknown"
        key = f"rl:{name}:{ip}"
        count = await _redis.incr(key)
        if count == 1:
            await _redis.expire(key, window_sec)
        if count > max_times:
            raise HTTPException(status_code=429, detail="操作太频繁，请 1 分钟后再试")

    return _check
