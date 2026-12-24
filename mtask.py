# mTask.py

import asyncio
import hashlib
import inspect
import json
import logging
import os
import signal
import time
import uuid
from collections import deque
from contextvars import ContextVar
from functools import wraps
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Callable, Dict, Optional, List, Awaitable, Tuple
from enum import Enum
import random

from croniter import croniter
import redis.asyncio as redis
from redis.exceptions import ConnectionError as RedisClientConnectionError
from pydantic import BaseModel, ValidationError

# NOTE: mtask no longer installs the uvloop event loop policy on import.
# Enable uvloop in your application entrypoint if desired (see example_usage.py).

# Queue name of the task currently being processed in this asyncio context.
# Used to detect pause_queue() calls made from inside a running task.
_current_worker_queue: ContextVar[Optional[str]] = ContextVar(
    "mtask_current_worker_queue", default=None
)

# ============================
# Helper Functions
# ============================


def calculate_backoff(retry_count: int, base_delay: int = 1, max_delay: int = 60) -> float:
    """Calculate exponential backoff with jitter."""
    delay = min(base_delay * (2 ** retry_count), max_delay)
    jitter = random.uniform(0, delay * 0.1)
    return delay + jitter


# Optional faster JSON via orjson (V9). Falls back to stdlib json when not
# installed. Safe for LREM matching: we always store and later compare the
# exact same string, so cross-process formatting differences do not matter.
try:
    import orjson as _orjson

    def _dumps(obj: Any) -> str:
        return _orjson.dumps(obj).decode("utf-8")

    def _loads(s: Any) -> Any:
        return _orjson.loads(s)
except ImportError:  # pragma: no cover - depends on environment
    def _dumps(obj: Any) -> str:
        return json.dumps(obj)

    def _loads(s: Any) -> Any:
        return json.loads(s)


# Bounded Redis LIST scans (heartbeat reap + DLQ listing). Full LRANGE 0,-1
# every promote tick (~0.5s) or on every DLQ helper call is unbounded and
# grows with queue depth; paginate instead. Same visible behavior.
_REDIS_LIST_SCAN_BATCH = 256


# ============================
# Lua Scripts
# ============================

# Atomically pop the highest-priority task from the priority zset and push it
# into the processing list. Without this, a crash between ZPOPMAX and RPUSH
# would lose the task forever (it exists only in process memory).
PRIORITY_DEQUEUE_LUA = """
local popped = redis.call('ZPOPMAX', KEYS[1], 1)
if popped[1] == nil then
    return false
end
redis.call('RPUSH', KEYS[2], popped[1])
return popped[1]
"""

# Atomically move the head of the main list into the processing list.
# Equivalent to LMOVE (Redis 6.2+) but works on any Redis with scripting.
LIST_DEQUEUE_LUA = """
local task = redis.call('LPOP', KEYS[1])
if task == false then
    return false
end
redis.call('RPUSH', KEYS[2], task)
return task
"""

# Atomically move tasks whose backoff period has expired from the delayed
# zset (score = ready-at timestamp) back into their target queue. Tasks with
# priority > 0 go to the priority zset, the rest to the main list.
PROMOTE_DELAYED_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for i, task_json in ipairs(due) do
    redis.call('ZREM', KEYS[1], task_json)
    local priority = 0
    local ok, task = pcall(cjson.decode, task_json)
    if ok and type(task) == 'table' and tonumber(task['priority']) then
        priority = tonumber(task['priority'])
    end
    if priority > 0 then
        redis.call('ZADD', KEYS[2], priority * 1000000 - tonumber(ARGV[1]), task_json)
    else
        redis.call('RPUSH', KEYS[3], task_json)
    end
end
return #due
"""


# ============================
# Task Models
# ============================


class TaskStatus(str, Enum):
    """Task status enumeration."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class TaskOutcome(str, Enum):
    """Explicit handler outcome; every non-member legacy return is SUCCESS."""
    SUCCESS = "success"
    RETRY = "retry"
    DISCARD = "discard"


class InternalTask(BaseModel):
    """Internal task representation with type safety."""
    id: str
    name: str
    kwargs: Dict[str, Any]
    status: str  # Using str for backward compatibility
    retry_count: int
    start_time: Optional[float] = None
    error: Optional[str] = None
    created_at: Optional[float] = None
    
    class Config:
        use_enum_values = True


# ============================
# Custom Exception Classes
# ============================


class mTaskError(Exception):
    """Base exception class for mTask."""

    pass


class RedisConnectionError(mTaskError):
    """Raised when there is a connection error with Redis."""

    pass


class TaskEnqueueError(mTaskError):
    """Raised when enqueueing a task fails."""

    pass


class TaskDequeueError(mTaskError):
    """Raised when dequeueing a task fails."""

    pass


class TaskRequeueError(mTaskError):
    """Raised when requeueing a task fails."""

    pass


class TaskProcessingError(mTaskError):
    """Raised when processing a task fails."""

    pass


class TaskFunctionNotFoundError(mTaskError):
    """Raised when the task function is not found in the registry."""

    pass


class _TaskRetryRequested(Exception):
    """Internal control flow for TaskOutcome.RETRY."""

    pass


# Deterministic failures that cannot succeed on retry: such tasks go
# straight to the DLQ instead of being retried with backoff.
NON_RETRYABLE_ERRORS = (ValidationError, TaskFunctionNotFoundError)


# ============================
# TaskQueue Class
# ============================


class TaskQueue:
    """
    Manages task queues using Redis with support for processing queues.
    """

    def __init__(
        self,
        redis_url: str = "redis://localhost:6379",
        logger: Optional[logging.Logger] = None,
        health_check_interval: int = 30,
        max_reconnect_attempts: int = 5,
        operation_timeout: float = 5.0,
        connect_timeout: float = 10.0,
        max_connections: int = 150,
    ):
        self.redis_url = redis_url
        self.redis: Optional[redis.Redis] = None
        self.logger = logger or logging.getLogger("TaskQueue")
        self.health_check_interval = health_check_interval
        self.max_reconnect_attempts = max_reconnect_attempts
        self.operation_timeout = operation_timeout
        self.connect_timeout = connect_timeout
        self.max_connections = max_connections
        self._connection_healthy = False
        self._health_check_task: Optional[asyncio.Task] = None
        self._reconnecting = False
        self._reconnect_task: Optional[asyncio.Task] = None
        # Lock is created lazily inside the running event loop
        # (Python 3.8/3.9 bind asyncio.Lock to the loop at creation time)
        self._connect_lock: Optional[asyncio.Lock] = None
        # Lua scripts are (re-)registered lazily per Redis client instance
        self._scripts_client: Optional[redis.Redis] = None
        self._priority_dequeue_script = None
        self._promote_delayed_script = None
        self._list_dequeue_script = None
        # Throttle delayed-promote so concurrent consumers do not each run it
        # on every wait. Maps queue_name -> last promote monotonic ts.
        self._last_promote: Dict[str, float] = {}
        self._promote_interval: float = 0.5

    def _get_connect_lock(self) -> asyncio.Lock:
        if self._connect_lock is None:
            self._connect_lock = asyncio.Lock()
        return self._connect_lock

    def _ensure_scripts(self) -> None:
        """(Re-)register Lua scripts when the Redis client changes.

        register_script() is local (computes SHA only); the Script object
        falls back to EVAL on NOSCRIPT, so this survives reconnects and
        Redis restarts.
        """
        if self._scripts_client is not self.redis:
            self._priority_dequeue_script = self.redis.register_script(
                PRIORITY_DEQUEUE_LUA
            )
            self._promote_delayed_script = self.redis.register_script(
                PROMOTE_DELAYED_LUA
            )
            self._list_dequeue_script = self.redis.register_script(
                LIST_DEQUEUE_LUA
            )
            self._scripts_client = self.redis

    async def connect(self):
        # Avoid repeated connects/log spam if we're already connected.
        if self.redis is not None and self._connection_healthy:
            return

        async with self._get_connect_lock():
            # Re-check under lock
            if self.redis is not None and self._connection_healthy:
                return

            try:
                # If a client exists but is unhealthy, close it before recreating.
                if self.redis is not None:
                    try:
                        await self.redis.close()
                    except Exception:
                        pass

                self.redis = redis.from_url(
                    self.redis_url,
                    encoding="utf-8",
                    decode_responses=True,
                    max_connections=self.max_connections,
                    socket_timeout=self.operation_timeout,
                    socket_connect_timeout=self.connect_timeout,
                    # No client-level retries: mtask has its own retry logic,
                    # and silent command retries can duplicate writes (RPUSH)
                    retry_on_timeout=False,
                )
                await asyncio.wait_for(self.redis.ping(), timeout=self.connect_timeout)
                self._connection_healthy = True
                self.logger.info(f"Connected to Redis at {self.redis_url}")

                # Start health check in background
                if not self._health_check_task or self._health_check_task.done():
                    self._health_check_task = asyncio.create_task(self._health_check_loop())
            except asyncio.TimeoutError:
                self._connection_healthy = False
                self.logger.error(
                    f"Connection to Redis timed out after {self.connect_timeout}s"
                )
                raise RedisConnectionError(
                    f"Connection to Redis timed out after {self.connect_timeout}s"
                )
            except Exception as e:
                self._connection_healthy = False
                self.logger.exception(f"Failed to connect to Redis: {e}")
                raise RedisConnectionError(f"Failed to connect to Redis: {e}") from e

    async def disconnect(self):
        # Stop health check and any in-flight reconnect
        for bg_task in (self._health_check_task, self._reconnect_task):
            if bg_task and not bg_task.done():
                bg_task.cancel()
                try:
                    await bg_task
                except asyncio.CancelledError:
                    pass
        
        if self.redis:
            close = getattr(self.redis, "aclose", None) or self.redis.close
            await close()
            self._connection_healthy = False
            self.logger.info("Disconnected from Redis")

    async def ensure_connected(self) -> None:
        """Ensure Redis client is initialized and responsive.

        This prevents producer-side usage errors where enqueue() is called
        before connect(), and provides a fast path during normal operation.

        When the connection is unhealthy this method FAILS FAST: it kicks off
        a single background reconnect (with backoff) and raises immediately
        instead of blocking every caller behind the connect lock for the
        whole reconnect cycle (which can take minutes).
        """
        # Fast path: client exists and marked healthy
        if self.redis is not None and self._connection_healthy:
            return

        # No client yet: perform the initial connect (short, bounded by
        # connect_timeout, so holding the lock here is fine)
        if self.redis is None:
            async with self._get_connect_lock():
                if self.redis is None:
                    await self.connect()
            if self.redis is not None and self._connection_healthy:
                return
            raise RedisConnectionError("Redis is not connected.")

        # Client exists but marked unhealthy: try one quick ping
        try:
            await asyncio.wait_for(self.redis.ping(), timeout=self.operation_timeout)
            self._connection_healthy = True
            return
        except Exception:
            self._connection_healthy = False

        # Fail fast for the caller; reconnect happens in the background
        self._start_background_reconnect()
        raise RedisConnectionError("Redis is not connected (reconnect in progress).")

    def _start_background_reconnect(self) -> None:
        """Start a single background reconnect task (idempotent)."""
        if self._reconnecting:
            return
        if self._reconnect_task is not None and not self._reconnect_task.done():
            return
        self._reconnect_task = asyncio.create_task(self._reconnect())

    async def _reconnect(self):
        """Attempt to reconnect to Redis with exponential backoff.

        The first attempt happens immediately; backoff sleeps occur only
        between failed attempts.
        """
        if self._reconnecting:
            return
        
        self._reconnecting = True
        try:
            attempt = 0
            while attempt < self.max_reconnect_attempts:
                attempt += 1
                self.logger.warning(
                    f"Attempting to reconnect to Redis "
                    f"(attempt {attempt}/{self.max_reconnect_attempts})..."
                )
                try:
                    if self.redis:
                        await self.redis.close()

                    self.redis = redis.from_url(
                        self.redis_url,
                        encoding="utf-8",
                        decode_responses=True,
                        max_connections=self.max_connections,
                        socket_timeout=self.operation_timeout,
                        socket_connect_timeout=self.connect_timeout,
                        retry_on_timeout=False,
                    )
                    await asyncio.wait_for(self.redis.ping(), timeout=self.connect_timeout)
                    self._connection_healthy = True
                    self.logger.info("Successfully reconnected to Redis")
                    return
                except asyncio.CancelledError:
                    raise
                except asyncio.TimeoutError:
                    self.logger.error(
                        f"Reconnection attempt {attempt} timed out after {self.connect_timeout}s"
                    )
                except Exception as e:
                    self.logger.error(f"Reconnection attempt {attempt} failed: {e}")

                if attempt < self.max_reconnect_attempts:
                    wait_time = min(2 ** attempt, 60)  # Exponential backoff, max 60s
                    self.logger.warning(f"Next reconnection attempt in {wait_time}s...")
                    await asyncio.sleep(wait_time)

            self.logger.error(
                f"Failed to reconnect to Redis after {self.max_reconnect_attempts} attempts"
            )
        finally:
            self._reconnecting = False
    
    async def _health_check_loop(self):
        """Periodically check Redis connection health."""
        while True:
            try:
                await asyncio.sleep(self.health_check_interval)
                
                if self.redis:
                    await asyncio.wait_for(self.redis.ping(), timeout=self.operation_timeout)
                    if not self._connection_healthy:
                        self._connection_healthy = True
                        self.logger.info("Redis connection healthy")
                else:
                    raise Exception("Redis client is None")
                    
            except asyncio.CancelledError:
                break
            except asyncio.TimeoutError:
                if self._connection_healthy:
                    self._connection_healthy = False
                    self.logger.error(f"Redis health check timed out after {self.operation_timeout}s")
                # Attempt to reconnect in background task to not block health check loop
                self._start_background_reconnect()
            except Exception as e:
                if self._connection_healthy:
                    self._connection_healthy = False
                    self.logger.error(f"Redis health check failed: {e}")
                
                # Attempt to reconnect in background task to not block health check loop
                self._start_background_reconnect()

    async def enqueue(
        self,
        queue_name: str,
        kwargs: Dict[str, Any] = None,
        priority: int = 0,
        max_task_size: int = 1024 * 1024,
    ) -> str:
        await self.ensure_connected()

        task = {
            "id": str(uuid.uuid4()),
            "name": queue_name,
            "kwargs": kwargs or {},
            "status": "pending",
            "retry_count": 0,
            "priority": priority,
        }

        try:
            task_json = _dumps(task)
        except (TypeError, ValueError) as e:
            self.logger.error(f"Task kwargs are not JSON-serializable: {e}")
            raise TaskEnqueueError(
                f"Task kwargs are not JSON-serializable: {e}"
            ) from e

        # Check task size
        task_size = len(task_json.encode('utf-8'))
        if task_size > max_task_size:
            error_msg = f"Task size ({task_size} bytes) exceeds maximum allowed size ({max_task_size} bytes)"
            self.logger.error(error_msg)
            raise ValueError(error_msg)

        try:
            if priority > 0:
                # Use sorted set for priority queues (higher score = higher priority)
                # Use negative timestamp as tiebreaker for same priority
                score = priority * 1000000 - time.time()
                await asyncio.wait_for(
                    self.redis.zadd(f"{queue_name}:priority", {task_json: score}),
                    timeout=self.operation_timeout
                )
                self.logger.debug(f"Enqueued task {task['id']} to priority queue '{queue_name}' with priority {priority}")
            else:
                # Use regular list for non-priority tasks (backward compatible)
                await asyncio.wait_for(
                    self.redis.rpush(queue_name, task_json),
                    timeout=self.operation_timeout
                )
                self.logger.debug(f"Enqueued task {task['id']} to queue '{queue_name}'")
            return task["id"]
        except asyncio.TimeoutError:
            self.logger.error(f"Enqueue operation timed out after {self.operation_timeout}s")
            raise TaskEnqueueError(f"Enqueue operation timed out after {self.operation_timeout}s")
        except Exception as e:
            self.logger.exception(f"Failed to enqueue task: {e}")
            raise TaskEnqueueError(f"Failed to enqueue task: {e}") from e

    async def promote_delayed(self, queue_name: str) -> None:
        """Move due delayed tasks back to the main/priority queues.

        Throttled per queue so concurrent callers do not each run the Lua
        script. Safe to call from a background loop and from dequeue.
        """
        await self.ensure_connected()
        self._ensure_scripts()
        now = time.monotonic()
        if now - self._last_promote.get(queue_name, 0.0) < self._promote_interval:
            return
        self._last_promote[queue_name] = now
        delayed_queue = f"{queue_name}:delayed"
        priority_queue = f"{queue_name}:priority"
        await asyncio.wait_for(
            self._promote_delayed_script(
                keys=[delayed_queue, priority_queue, queue_name],
                args=[time.time(), 100],
            ),
            timeout=self.operation_timeout,
        )

    async def dequeue(self, queue_name: str = "default") -> Optional[Dict[str, Any]]:
        """Non-blocking dequeue. Prefer dequeue_blocking() in workers.

        Returns a task dict with '_task_json' field containing the JSON string
        stored in processing queue (needed for mark_completed with LREM).
        """
        await self.ensure_connected()
        self._ensure_scripts()

        processing_queue = f"{queue_name}:processing"
        priority_queue = f"{queue_name}:priority"
        delayed_queue = f"{queue_name}:delayed"
        
        try:
            await self.promote_delayed(queue_name)

            # Try priority queue first: ZPOPMAX + RPUSH-to-processing is done
            # atomically in Lua, so a crash cannot lose the task in between
            task_json = await asyncio.wait_for(
                self._priority_dequeue_script(
                    keys=[priority_queue, processing_queue]
                ),
                timeout=self.operation_timeout,
            )
            if task_json:
                task = await self._prepare_dequeued_task(
                    task_json, queue_name, processing_queue, delayed_queue
                )
                if task is not None:
                    self.logger.debug(
                        f"Dequeued priority task {task['id']} from queue '{queue_name}' "
                        f"to processing '{processing_queue}'"
                    )
                    return task
                # Poison message or legacy backoff task was filtered out:
                # fall through to the regular queue so it is not starved
            
            # Regular queue: atomic LPOP+RPUSH via Lua (works on any Redis
            # version, unlike LMOVE which needs 6.2+). Loop to skip over
            # poison messages / legacy backoff entries without starving.
            while True:
                task_json = await asyncio.wait_for(
                    self._list_dequeue_script(
                        keys=[queue_name, processing_queue]
                    ),
                    timeout=self.operation_timeout
                )
                if not task_json:
                    # No task available
                    return None

                task = await self._prepare_dequeued_task(
                    task_json, queue_name, processing_queue, delayed_queue
                )
                if task is not None:
                    self.logger.debug(
                        f"Dequeued task {task['id']} from queue '{queue_name}' "
                        f"to processing '{processing_queue}'"
                    )
                    return task
        except asyncio.TimeoutError:
            self.logger.error(f"Dequeue operation timed out after {self.operation_timeout}s")
            raise TaskDequeueError(f"Dequeue operation timed out after {self.operation_timeout}s")
        except Exception as e:
            self.logger.exception(
                f"Failed to dequeue task from queue '{queue_name}': {e}"
            )
            raise TaskDequeueError(
                f"Failed to dequeue task from queue '{queue_name}': {e}"
            ) from e

    async def dequeue_blocking(
        self,
        queue_name: str = "default",
        timeout: float = 1.0,
    ) -> Optional[Dict[str, Any]]:
        """Block until a task is available or timeout elapses.

        Priority tasks are checked first (non-blocking Lua). The regular
        list uses BLMOVE (atomic LPOP+RPUSH into processing) so a crash
        cannot lose the task between pop and processing.
        """
        await self.ensure_connected()
        self._ensure_scripts()

        processing_queue = f"{queue_name}:processing"
        priority_queue = f"{queue_name}:priority"
        delayed_queue = f"{queue_name}:delayed"
        deadline = time.monotonic() + max(timeout, 0.05)

        try:
            while time.monotonic() < deadline:
                await self.promote_delayed(queue_name)

                task_json = await asyncio.wait_for(
                    self._priority_dequeue_script(
                        keys=[priority_queue, processing_queue]
                    ),
                    timeout=self.operation_timeout,
                )
                if task_json:
                    task = await self._prepare_dequeued_task(
                        task_json, queue_name, processing_queue, delayed_queue
                    )
                    if task is not None:
                        return task
                    continue

                remaining = max(0.05, deadline - time.monotonic())
                task_json = await self._blmove_to_processing(
                    queue_name, processing_queue, remaining
                )
                if not task_json:
                    return None

                task = await self._prepare_dequeued_task(
                    task_json, queue_name, processing_queue, delayed_queue
                )
                if task is not None:
                    return task
            return None
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.logger.exception(
                f"Failed to blocking-dequeue from queue '{queue_name}': {e}"
            )
            raise TaskDequeueError(
                f"Failed to dequeue task from queue '{queue_name}': {e}"
            ) from e

    async def _blmove_to_processing(
        self, queue_name: str, processing_queue: str, timeout: float
    ) -> Optional[str]:
        """Atomically move one list element into processing, blocking.

        Falls back to a short poll via the Lua LPOP+RPUSH script when BLMOVE
        is unavailable (older Redis / fakeredis without BLMOVE).
        """
        try:
            block_for = max(0.05, float(timeout))
            try:
                # redis-py 6/7: blmove(src, dest, timeout, srcdir, destdir)
                return await self.redis.blmove(
                    queue_name,
                    processing_queue,
                    block_for,
                    "LEFT",
                    "RIGHT",
                )
            except TypeError:
                # redis-py 5: blmove(src, dest, srcdir, destdir, timeout)
                return await self.redis.blmove(
                    queue_name,
                    processing_queue,
                    "LEFT",
                    "RIGHT",
                    block_for,
                )
        except (TypeError, AttributeError, NotImplementedError):
            pass
        except Exception as e:
            err = str(e).lower()
            if "unknown command" not in err and "blmove" not in err and "timeout is negative" not in err:
                raise

        await asyncio.sleep(min(timeout, 0.1))
        task_json = await asyncio.wait_for(
            self._list_dequeue_script(
                keys=[queue_name, processing_queue]
            ),
            timeout=self.operation_timeout,
        )
        return task_json or None

    async def _prepare_dequeued_task(
        self,
        task_json: str,
        queue_name: str,
        processing_queue: str,
        delayed_queue: str,
    ) -> Optional[Dict[str, Any]]:
        """Validate a task that was just moved into the processing list.

        Returns the parsed task dict (with "_task_json" set for later LREM),
        or None when the entry was filtered out:
        - unparseable JSON (poison message) is moved to the DLQ instead of
          cycling through processing/recovery forever;
        - legacy tasks carrying a future "retry_after" field (written by
          older mtask versions) are migrated into the delayed zset.
        """
        try:
            task = _loads(task_json)
        except (json.JSONDecodeError, ValueError):
            self.logger.error(
                f"Unparseable task in queue '{queue_name}', moving to DLQ: {task_json[:200]!r}"
            )
            await asyncio.wait_for(
                self.redis.lrem(processing_queue, 1, task_json),
                timeout=self.operation_timeout
            )
            await asyncio.wait_for(
                self.redis.rpush(f"{queue_name}:dlq", task_json),
                timeout=self.operation_timeout
            )
            return None

        # Legacy backoff format: "retry_after" stored in the task body
        retry_after = task.get("retry_after") if isinstance(task, dict) else None
        if retry_after:
            if time.time() < retry_after:
                # Still in backoff: migrate to the delayed zset
                self.logger.debug(
                    f"Task {task.get('id')} still in backoff "
                    f"(legacy retry_after), moving to delayed zset"
                )
                task.pop("retry_after", None)
                migrated_json = _dumps(task)
                await asyncio.wait_for(
                    self.redis.lrem(processing_queue, 1, task_json),
                    timeout=self.operation_timeout
                )
                await asyncio.wait_for(
                    self.redis.zadd(delayed_queue, {migrated_json: retry_after}),
                    timeout=self.operation_timeout
                )
                return None
            # Backoff expired: strip the marker and refresh the processing entry
            task.pop("retry_after", None)
            new_task_json = _dumps(task)
            await asyncio.wait_for(
                self.redis.lrem(processing_queue, 1, task_json),
                timeout=self.operation_timeout
            )
            await asyncio.wait_for(
                self.redis.rpush(processing_queue, new_task_json),
                timeout=self.operation_timeout
            )
            task_json = new_task_json

        if not isinstance(task, dict) or "id" not in task:
            self.logger.error(
                f"Malformed task in queue '{queue_name}', moving to DLQ: {task_json[:200]!r}"
            )
            await asyncio.wait_for(
                self.redis.lrem(processing_queue, 1, task_json),
                timeout=self.operation_timeout
            )
            await asyncio.wait_for(
                self.redis.rpush(f"{queue_name}:dlq", task_json),
                timeout=self.operation_timeout
            )
            return None

        # Crash-loop protection (V1): bump the per-task delivery counter in
        # Redis. It is stored OUTSIDE the task body (a hash) so it survives a
        # process crash and does not require rewriting the processing entry.
        try:
            attempts = await asyncio.wait_for(
                self.redis.hincrby(f"{queue_name}:attempts", task["id"], 1),
                timeout=self.operation_timeout,
            )
            task["_delivery_attempts"] = attempts
        except Exception as e:
            # Counter is best-effort; never block delivery on it
            self.logger.warning(
                f"Failed to track delivery attempts for task {task.get('id')}: {e}"
            )

        # Store task_json for mark_completed (LREM needs exact value)
        task["_task_json"] = task_json
        return task

    async def clear_delivery_attempts(self, queue_name: str, task_id: str) -> None:
        """Drop the delivery counter for a task that reached a terminal state.

        Called on success / DLQ / non-retryable so the {queue}:attempts hash
        does not accumulate stale entries (V1).
        """
        try:
            await self.ensure_connected()
            await asyncio.wait_for(
                self.redis.hdel(f"{queue_name}:attempts", task_id),
                timeout=self.operation_timeout,
            )
        except Exception as e:
            self.logger.debug(
                f"Failed to clear delivery attempts for task {task_id}: {e}"
            )

    async def requeue(self, task: Dict[str, Any], queue_name: str = "default", apply_backoff: bool = True) -> None:
        await self.ensure_connected()

        task["status"] = "pending"
        task.pop("start_time", None)
        # Remove internal fields before serialization to avoid data growth
        task.pop("_task_json", None)
        # Delivery counter lives in Redis ({queue}:attempts), not in the body
        task.pop("_delivery_attempts", None)
        # Legacy backoff marker (older mtask versions): backoff is now
        # scheduled via the delayed zset, not stored in the task body
        task.pop("retry_after", None)
        priority = task.get("priority", 0)
        
        try:
            task_json = _dumps(task)

            if apply_backoff and task.get("retry_count", 0) > 0:
                # Park the task in the delayed zset until the backoff expires.
                # It is promoted back to its queue by dequeue() (Lua script),
                # so it neither blocks the queue nor gets shuffled around.
                backoff_delay = calculate_backoff(task["retry_count"])
                retry_at = time.time() + backoff_delay
                await asyncio.wait_for(
                    self.redis.zadd(f"{queue_name}:delayed", {task_json: retry_at}),
                    timeout=self.operation_timeout
                )
                self.logger.debug(
                    f"Task {task['id']} parked in delayed queue for {backoff_delay:.2f}s "
                    f"(retry {task['retry_count']}, ready at {retry_at})"
                )
            elif priority > 0:
                # Re-enqueue to priority queue
                score = priority * 1000000 - time.time()
                await asyncio.wait_for(
                    self.redis.zadd(f"{queue_name}:priority", {task_json: score}),
                    timeout=self.operation_timeout
                )
                self.logger.debug(
                    f"Requeued task {task['id']} to priority queue '{queue_name}' (retry {task['retry_count']})"
                )
            else:
                # Re-enqueue to regular queue
                await asyncio.wait_for(
                    self.redis.rpush(queue_name, task_json),
                    timeout=self.operation_timeout
                )
                self.logger.debug(
                    f"Requeued task {task['id']} to queue '{queue_name}' (retry {task['retry_count']})"
                )
        except asyncio.TimeoutError:
            self.logger.error(f"Requeue operation timed out after {self.operation_timeout}s")
            raise TaskRequeueError(f"Requeue operation timed out after {self.operation_timeout}s")
        except Exception as e:
            self.logger.exception(f"Failed to requeue task '{task['id']}': {e}")
            raise TaskRequeueError(f"Failed to requeue task '{task['id']}': {e}") from e

    async def mark_completed(
        self, 
        task_json: str, 
        queue_name: str,
        max_retries: int = 3,
        retry_delay: float = 1.0
    ) -> None:
        """
        Mark a task as completed by removing it from the processing queue.
        
        Includes retry logic for timeout errors to handle connection pool contention.
        
        Args:
            task_json: The exact JSON string of the task (as stored in processing list)
            queue_name: Name of the queue
            max_retries: Maximum number of retry attempts on timeout (default: 3)
            retry_delay: Base delay between retries in seconds (default: 1.0)
        """
        processing_queue = f"{queue_name}:processing"
        
        # Extract task_id for logging
        try:
            task = _loads(task_json)
            task_id = task.get("id", "unknown")
        except (json.JSONDecodeError, ValueError):
            task_id = "unknown"
        
        last_error = None
        for attempt in range(max_retries + 1):
            try:
                await self.ensure_connected()
                # LREM removes element by value from List
                # count=1 means remove first occurrence (from head)
                deleted = await asyncio.wait_for(
                    self.redis.lrem(processing_queue, 1, task_json),
                    timeout=self.operation_timeout
                )
                if deleted:
                    self.logger.info(
                        f"Task {task_id} marked as completed and removed from processing '{processing_queue}'."
                    )
                else:
                    self.logger.warning(
                        f"Task {task_id} was not found in processing queue '{processing_queue}'."
                    )
                return  # Success, exit
                
            except asyncio.TimeoutError as e:
                last_error = e
                if attempt < max_retries:
                    delay = retry_delay * (2 ** attempt)  # Exponential backoff
                    self.logger.warning(
                        f"Mark completed timed out for task {task_id}, "
                        f"retrying in {delay:.1f}s (attempt {attempt + 1}/{max_retries + 1})"
                    )
                    await asyncio.sleep(delay)
                else:
                    self.logger.error(
                        f"Mark completed failed for task {task_id} after {max_retries + 1} attempts"
                    )
            except (RedisClientConnectionError, RedisConnectionError) as e:
                self.logger.warning(
                    "Mark completed connection error for task %s (attempt %s/%s): %s",
                    task_id,
                    attempt + 1,
                    max_retries + 1,
                    e,
                )
                self._connection_healthy = False
                if attempt < max_retries:
                    delay = retry_delay * (2 ** attempt)
                    await asyncio.sleep(delay)
                else:
                    raise TaskProcessingError(
                        f"Failed to mark task {task_id} as completed: {e}"
                    ) from e
            except Exception as e:
                self.logger.exception(f"Failed to mark task {task_id} as completed: {e}")
                raise TaskProcessingError(
                    f"Failed to mark task {task_id} as completed: {e}"
                ) from e
        
        # All retries exhausted
        raise TaskProcessingError(
            f"Mark completed operation timed out for task {task_id} after {max_retries + 1} attempts"
        )

    async def recover_processing_tasks(self, queue_name: str):
        """
        Recover tasks from processing queue (List) back to main queue.
        
        This is called at startup to recover tasks that were left in processing
        due to a crash or unexpected shutdown.
        """
        await self.ensure_connected()
        processing_queue = f"{queue_name}:processing"
        main_queue = queue_name
        try:
            # First check if the key exists and its type
            key_type = await asyncio.wait_for(
                self.redis.type(processing_queue),
                timeout=self.operation_timeout
            )
            
            if key_type == "none":
                return
            
            # Handle migration from old Hash format to new List format
            if key_type == "hash":
                await self._migrate_processing_hash_to_list(queue_name)
                key_type = "list"
            
            if key_type != "list":
                self.logger.warning(
                    f"Processing queue '{processing_queue}' has unexpected type '{key_type}', skipping recovery"
                )
                return
            
            # Get count of tasks in processing
            total_tasks = await asyncio.wait_for(
                self.redis.llen(processing_queue),
                timeout=self.operation_timeout
            )
            
            if total_tasks == 0:
                return
            
            recovered = 0
            
            # Move all tasks from processing back to main queue using RPOPLPUSH
            # This is atomic and preserves order
            while True:
                try:
                    task_json = await asyncio.wait_for(
                        self.redis.rpoplpush(processing_queue, main_queue),
                        timeout=self.operation_timeout
                    )
                    if not task_json:
                        break
                    recovered += 1
                    
                    if recovered % 500 == 0 and recovered < total_tasks:
                        self.logger.info(
                            f"Recovery progress: {recovered}/{total_tasks} tasks moved from '{processing_queue}' to '{main_queue}'"
                        )
                except Exception:
                    break
            
            if recovered > 0:
                self.logger.info(
                    f"Recovered {recovered} tasks from processing '{processing_queue}' back to main '{main_queue}'."
                )
        except asyncio.TimeoutError:
            self.logger.error(f"Recovery operation timed out after {self.operation_timeout}s")
        except Exception as e:
            self.logger.exception(
                f"Failed to recover tasks from processing queue '{processing_queue}': {e}"
            )
    
    async def _migrate_processing_hash_to_list(self, queue_name: str):
        """Migrate processing queue from Hash to List format (one-time migration)."""
        processing_queue = f"{queue_name}:processing"
        self.logger.info(f"Migrating processing queue '{processing_queue}' from Hash to List format...")
        
        try:
            # Get all tasks from Hash
            tasks = await asyncio.wait_for(
                self.redis.hgetall(processing_queue),
                timeout=self.operation_timeout
            )
            
            if not tasks:
                await self.redis.delete(processing_queue)
                return
            
            # Convert to List
            temp_list = f"{processing_queue}:migration_temp"
            pipe = self.redis.pipeline()
            for task_id, task_json in tasks.items():
                pipe.rpush(temp_list, task_json)
            await pipe.execute()
            
            # Atomic rename (delete old, rename temp)
            await self.redis.delete(processing_queue)
            await self.redis.rename(temp_list, processing_queue)
            
            self.logger.info(
                f"Successfully migrated {len(tasks)} tasks in '{processing_queue}' from Hash to List format."
            )
        except Exception as e:
            self.logger.exception(f"Failed to migrate processing queue '{processing_queue}': {e}")

    async def get_task_count(self, queue_name: str) -> int:
        try:
            await self.ensure_connected()
            count = await asyncio.wait_for(
                self.redis.llen(queue_name),
                timeout=self.operation_timeout
            )
            return count
        except asyncio.TimeoutError:
            self.logger.error(f"Get task count timed out after {self.operation_timeout}s")
            return 0
        except Exception as e:
            self.logger.error(f"Failed to get task count for '{queue_name}': {e}")
            return 0

    async def get_processing_task_count(self, queue_name: str) -> int:
        processing_queue = f"{queue_name}:processing"
        try:
            await self.ensure_connected()
            count = await asyncio.wait_for(
                self.redis.llen(processing_queue),
                timeout=self.operation_timeout
            )
            return count
        except asyncio.TimeoutError:
            self.logger.error(f"Get processing task count timed out after {self.operation_timeout}s")
            return 0
        except Exception as e:
            self.logger.error(
                f"Failed to get processing task count for '{queue_name}': {e}"
            )
            return 0

    async def get_queue_depth(self, queue_name: str) -> int:
        """Ready work: main list + priority zset + delayed zset."""
        try:
            await self.ensure_connected()
            timeout = self.operation_timeout
            main = await asyncio.wait_for(
                self.redis.llen(queue_name), timeout=timeout
            )
            priority = await asyncio.wait_for(
                self.redis.zcard(f"{queue_name}:priority"), timeout=timeout
            )
            delayed = await asyncio.wait_for(
                self.redis.zcard(f"{queue_name}:delayed"), timeout=timeout
            )
            return int(main or 0) + int(priority or 0) + int(delayed or 0)
        except Exception as e:
            self.logger.error(f"Failed to get queue depth for '{queue_name}': {e}")
            return 0

    async def set_heartbeat(self, queue_name: str, task_id: str) -> None:
        try:
            await self.ensure_connected()
            await asyncio.wait_for(
                self.redis.hset(
                    f"{queue_name}:heartbeats", task_id, str(time.time())
                ),
                timeout=self.operation_timeout,
            )
        except Exception as e:
            self.logger.debug(
                f"Failed to set heartbeat for task {task_id}: {e}"
            )

    async def clear_heartbeat(self, queue_name: str, task_id: str) -> None:
        try:
            await self.ensure_connected()
            await asyncio.wait_for(
                self.redis.hdel(f"{queue_name}:heartbeats", task_id),
                timeout=self.operation_timeout,
            )
        except Exception as e:
            self.logger.debug(
                f"Failed to clear heartbeat for task {task_id}: {e}"
            )

    async def get_heartbeats(self, queue_name: str) -> Dict[str, float]:
        try:
            await self.ensure_connected()
            raw = await asyncio.wait_for(
                self.redis.hgetall(f"{queue_name}:heartbeats"),
                timeout=self.operation_timeout,
            )
            result: Dict[str, float] = {}
            for key, value in (raw or {}).items():
                try:
                    result[key] = float(value)
                except (TypeError, ValueError):
                    continue
            return result
        except Exception as e:
            self.logger.debug(
                f"Failed to read heartbeats for '{queue_name}': {e}"
            )
            return {}


# ============================
# Worker Class
# ============================


class Worker:
    def __init__(
        self,
        task_queue: TaskQueue,
        task_registry: Dict[str, Dict[str, Any]],
        task_registry_lock: asyncio.Lock,
        retry_limit: int = 3,
        queue_name: str = "default",
        concurrency: int = 1,
        logger: Optional[logging.Logger] = None,
        enable_dlq: bool = True,
        move_to_dlq_callback: Optional[Callable] = None,
        record_metric_callback: Optional[Callable] = None,
        inflight_gate: Optional[Any] = None,
    ):
        self.task_queue = task_queue
        self.retry_limit = retry_limit
        self.queue_name = queue_name
        self.task_registry = task_registry
        self.task_registry_lock = task_registry_lock
        self.concurrency = concurrency
        self._running = False
        self._workers: List[asyncio.Task] = []
        self._active_tasks: int = 0
        self.logger = logger or logging.getLogger(f"Worker-{queue_name}")
        self.enable_dlq = enable_dlq
        self.move_to_dlq_callback = move_to_dlq_callback
        self.record_metric_callback = record_metric_callback
        self.inflight_gate = inflight_gate
        # Grace period after a timeout cancellation before the slot is freed
        # regardless of whether the coroutine honoured the cancel (V3).
        self.cancel_grace_period: float = 1.0
        # Strong references so detached/background tasks are not GC'd (V3/V7)
        self._detached_tasks: set = set()
        self._bg_tasks: set = set()
        self._handler_tasks: set = set()
        self._semaphore: Optional[asyncio.Semaphore] = None

        self.logger.debug(
            f"Worker initialized with concurrency={concurrency} for queue '{queue_name}'"
        )

    def _spawn_callback(self, callback: Optional[Callable], task: Dict[str, Any], reason: str) -> None:
        """Run an on_task_requeued callback off the worker hot path (V7).

        A slow or hanging callback must not hold the concurrency slot, so it
        runs as a tracked background task with exceptions logged.
        """
        if callback is None:
            return

        cb_task = asyncio.ensure_future(callback(task, reason))
        self._bg_tasks.add(cb_task)

        def _on_done(t: asyncio.Task) -> None:
            self._bg_tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                self.logger.error(
                    "on_task_requeued callback failed: %r", t.exception()
                )

        cb_task.add_done_callback(_on_done)

    async def _requeue_task(
        self,
        task: Dict[str, Any],
        reason: str,
        callback: Optional[Callable],
        *,
        apply_backoff: bool = True,
    ) -> None:
        """Requeue and emit the single on_task_requeued contract."""
        await self.task_queue.requeue(
            task, queue_name=self.queue_name, apply_backoff=apply_backoff
        )
        if self.record_metric_callback:
            await self.record_metric_callback(self.queue_name, "requeued")
        self._spawn_callback(callback, task, reason)

    async def _acquire_global_slot(self) -> bool:
        if self.inflight_gate is None:
            return False
        acquire = getattr(self.inflight_gate, "acquire", None)
        if acquire is not None:
            await acquire(self.queue_name)
            return True
        while not self.inflight_gate.try_acquire():
            await asyncio.sleep(0.05)
        return True

    async def start(self):
        if self._running:
            self.logger.warning("Worker is already running.")
            return

        self._running = True
        self._semaphore = asyncio.Semaphore(self.concurrency)
        self.logger.info(
            f"Starting consumer for queue '{self.queue_name}' "
            f"(concurrency={self.concurrency})"
        )
        consumer = asyncio.create_task(self._consumer_loop())
        self._workers.append(consumer)

    async def _consumer_loop(self):
        """One blocking consumer per queue; handlers run under a semaphore."""
        while self._running:
            try:
                if self._semaphore is None:
                    self._semaphore = asyncio.Semaphore(self.concurrency)
                await self._semaphore.acquire()
                if not self._running:
                    self._semaphore.release()
                    break
                try:
                    task = await self.task_queue.dequeue_blocking(
                        queue_name=self.queue_name, timeout=1.0
                    )
                except asyncio.CancelledError:
                    self._semaphore.release()
                    raise
                except Exception as e:
                    self.logger.exception(
                        f"Consumer for '{self.queue_name}': dequeue error: {e}"
                    )
                    self._semaphore.release()
                    await asyncio.sleep(1)
                    continue

                if not task:
                    self._semaphore.release()
                    continue

                global_slot = False
                try:
                    global_slot = await self._acquire_global_slot()
                except asyncio.CancelledError:
                    await self._return_if_still_processing(task)
                    self._semaphore.release()
                    raise
                except Exception:
                    await self._return_if_still_processing(task)
                    self._semaphore.release()
                    raise

                self.logger.info(
                    f"Dequeued task {task['id']} from queue '{self.queue_name}'"
                )
                handle = asyncio.create_task(
                    self._run_claimed_task(task, global_slot)
                )
                self._handler_tasks.add(handle)
                handle.add_done_callback(self._handler_tasks.discard)
            except asyncio.CancelledError:
                self.logger.info(
                    f"Consumer for '{self.queue_name}': Received shutdown signal."
                )
                break
            except Exception as e:
                self.logger.exception(
                    f"Consumer for '{self.queue_name}': Unexpected error: {e}"
                )
                await asyncio.sleep(1)

    def _release_slot(self, global_slot: bool = True) -> None:
        if self._semaphore is not None:
            self._semaphore.release()
        if self.inflight_gate is not None and global_slot:
            try:
                self.inflight_gate.release(self.queue_name)
            except TypeError:
                self.inflight_gate.release()

    async def _run_claimed_task(
        self, task: Dict[str, Any], global_slot: bool = True
    ) -> None:
        try:
            await self.process_task(task, worker_id=1)
        except asyncio.CancelledError:
            await self._return_if_still_processing(task)
            raise
        except Exception:
            self.logger.exception(
                f"Unhandled error processing task {task.get('id')} "
                f"on queue '{self.queue_name}'"
            )
        finally:
            self._release_slot(global_slot)

    async def _return_if_still_processing(self, task: Dict[str, Any]) -> None:
        """If process_task never ran, put the claimed task back on the queue."""
        task_json = task.get("_task_json")
        if not task_json:
            return
        try:
            removed = await asyncio.wait_for(
                self.task_queue.redis.lrem(
                    f"{self.queue_name}:processing", 1, task_json
                ),
                timeout=self.task_queue.operation_timeout,
            )
            if not removed:
                return
            await self.task_queue.requeue(
                task, queue_name=self.queue_name, apply_backoff=False
            )
            self.logger.info(
                f"Returned unstarted task {task.get('id')} to queue '{self.queue_name}'"
            )
        except Exception as e:
            self.logger.error(
                f"Failed to return unstarted task {task.get('id')}: {e}"
            )

    async def stop(self, graceful: bool = True, timeout: int = 30):
        """Stop workers, optionally waiting for active tasks to complete."""
        if not self._running:
            self.logger.warning("Worker is not running.")
            return

        self._running = False
        
        if graceful and self._active_tasks > 0:
            self.logger.info(f"Gracefully stopping workers, waiting for {self._active_tasks} active tasks...")
            start_time = time.monotonic()
            
            while self._active_tasks > 0:
                elapsed = time.monotonic() - start_time
                if elapsed >= timeout:
                    self.logger.warning(
                        f"Graceful shutdown timeout reached after {timeout}s, "
                        f"{self._active_tasks} tasks still active. Forcing shutdown."
                    )
                    break
                await asyncio.sleep(0.5)
        
        self.logger.info("Stopping workers...")
        to_cancel = list(self._workers) + list(self._handler_tasks)
        for worker_task in to_cancel:
            worker_task.cancel()

        if to_cancel:
            await asyncio.gather(*to_cancel, return_exceptions=True)
        self._workers.clear()
        self._handler_tasks.clear()
        self.logger.info("Workers stopped.")

    async def _run_with_timeout(self, coro: Awaitable, timeout: Optional[float]):
        """Run a coroutine, enforcing a timeout that frees the worker slot.

        Unlike asyncio.wait_for, which waits indefinitely for an
        uncooperative coroutine to finish cancelling, this method cancels the
        task, waits only a short grace period, and then returns control even
        if the task ignored the cancellation. The still-running coroutine is
        detached (a strong reference is kept so it is not garbage-collected)
        and raises asyncio.TimeoutError to the caller. This guarantees the
        concurrency slot is released on timeout (V3).
        """
        if not timeout:
            return await coro

        coro_task = asyncio.ensure_future(coro)
        try:
            done, _ = await asyncio.wait({coro_task}, timeout=timeout)
            if coro_task in done:
                # Propagate result/exception
                return coro_task.result()

            coro_task.cancel()
            # Give the task a short window to honour the cancellation
            await asyncio.wait({coro_task}, timeout=self.cancel_grace_period)
            if not coro_task.done():
                self.logger.warning(
                    "Task did not stop within %.1fs grace after timeout; "
                    "detaching it so the worker slot is freed (it may keep "
                    "running in the background).",
                    self.cancel_grace_period,
                )
                self._detached_tasks.add(coro_task)
                coro_task.add_done_callback(self._detached_tasks.discard)
            raise asyncio.TimeoutError
        except asyncio.CancelledError:
            # The waiter (process_task / worker.stop) was cancelled, e.g.
            # pause_queue after shutdown_timeout. Cancel the inner handler
            # task too so it cannot keep running detached in the background.
            await self._cancel_inner_coro_task(coro_task)
            raise

    @staticmethod
    def _retrieve_task_exception(task: asyncio.Task) -> None:
        """Consume a finished task's exception so asyncio does not log it."""
        if not task.done() or task.cancelled():
            return
        try:
            task.exception()
        except asyncio.CancelledError:
            pass

    async def _cancel_inner_coro_task(self, coro_task: asyncio.Task) -> None:
        """Cancel ``coro_task`` and drain it, or detach with exception retrieval."""
        if not coro_task.done():
            coro_task.cancel()
            try:
                await asyncio.wait(
                    {coro_task}, timeout=self.cancel_grace_period
                )
            except asyncio.CancelledError:
                pass
        if coro_task.done():
            self._retrieve_task_exception(coro_task)
            return
        self.logger.warning(
            "Task did not stop within %.1fs grace after cancellation; "
            "detaching it so the worker slot is freed (it may keep "
            "running in the background).",
            self.cancel_grace_period,
        )
        self._detached_tasks.add(coro_task)

        def _on_done(task: asyncio.Task) -> None:
            self._detached_tasks.discard(task)
            self._retrieve_task_exception(task)

        coro_task.add_done_callback(_on_done)

    async def process_task(self, task: Dict[str, Any], worker_id: int):
        queue_name = task["name"]
        kwargs = task.get("kwargs", {})
        self._active_tasks += 1
        # Save the exact JSON stored in the processing list BEFORE any
        # requeue() call: requeue() pops "_task_json" from the task dict,
        # and the finally block below needs it for LREM cleanup.
        task_json = task.get("_task_json")
        # When True, the finally block keeps the processing entry in place
        # (for startup recovery) instead of removing it (V4).
        keep_in_processing = False
        # Mark this asyncio context as "inside a worker task" so that
        # pause_queue() can detect re-entrant calls (see mTask.pause_queue).
        ctx_token = _current_worker_queue.set(self.queue_name)
        heartbeat_task: Optional[asyncio.Task] = None
        
        try:
            # Read without lock - task_registry is immutable after startup
            # Python dict.get() is thread-safe for simple reads due to GIL
            task_info = self.task_registry.get(queue_name, {})
            func = task_info.get("func")
            timeout = task_info.get("timeout")
            on_task_requeued = task_info.get("on_task_requeued")
            # Cached at registration (V5) - avoids inspect.signature per task
            model_param_name = task_info.get("model_param_name")
            model_class = task_info.get("model_class")
            heartbeat_interval = task_info.get("heartbeat_interval")
            if heartbeat_interval:
                heartbeat_task = asyncio.create_task(
                    self._heartbeat_loop(task["id"], heartbeat_interval)
                )
            
            if not func:
                self.logger.error(f"Task function for queue '{queue_name}' not found.")
                raise TaskFunctionNotFoundError(
                    f"Task function for queue '{queue_name}' not found."
                )

            # Crash-loop / redelivery protection (V1): the delivery counter
            # lives in Redis and survives process death, unlike retry_count
            # which only advances inside the except handlers below.
            delivery_attempts = task.get("_delivery_attempts")
            if (
                delivery_attempts is not None
                and delivery_attempts > self.retry_limit + 1
            ):
                error_msg = (
                    f"Task exceeded max delivery attempts "
                    f"({delivery_attempts} > {self.retry_limit + 1}); "
                    f"likely crashing the worker on each run"
                )
                self.logger.error(
                    f"Worker {worker_id}: Task {task['id']} {error_msg}"
                )
                if self.record_metric_callback:
                    await self.record_metric_callback(self.queue_name, "failed")
                if self.enable_dlq and self.move_to_dlq_callback:
                    await self.move_to_dlq_callback(task, self.queue_name, error_msg)
                await self.task_queue.clear_delivery_attempts(self.queue_name, task["id"])
                return
    
            # Execute the task
            task["start_time"] = time.time()
            self.logger.info(
                f"Worker {worker_id}: Executing task {task['id']} from queue '{queue_name}'"
            )

            if model_param_name and model_class:
                data_model = model_class(**kwargs)
                self.logger.info(
                    f"Worker {worker_id}: Executing task {task['id']} - '{queue_name}' with data={data_model}"
                )
                # Pass the model using the actual parameter name from the signature
                call_kwargs = {model_param_name: data_model}
                result = await self._run_with_timeout(func(**call_kwargs), timeout)
            else:
                self.logger.info(
                    f"Worker {worker_id}: Executing task {task['id']} - '{queue_name}' with kwargs={kwargs}"
                )
                result = await self._run_with_timeout(func(**kwargs), timeout)

            # Identity checks are intentional: legacy values such as the
            # strings "retry" and "discard" remain successful completions.
            if result is TaskOutcome.RETRY:
                raise _TaskRetryRequested()
            if result is TaskOutcome.DISCARD:
                if self.record_metric_callback:
                    await self.record_metric_callback(self.queue_name, "discarded")
                await self.task_queue.clear_delivery_attempts(
                    self.queue_name, task["id"]
                )
                self.logger.info(
                    f"Worker {worker_id}: Task {task['id']} discarded by handler."
                )
                return

            # Record successful completion metrics
            execution_time = time.time() - task["start_time"]
            if self.record_metric_callback:
                await self.record_metric_callback(self.queue_name, "completed")
                await self.record_metric_callback(self.queue_name, "execution_time", execution_time)
            # Task done for good: drop its delivery counter (V1)
            await self.task_queue.clear_delivery_attempts(self.queue_name, task["id"])
            
            self.logger.info(
                f"Worker {worker_id}: Task {task['id']} completed successfully in {execution_time:.2f}s."
            )
        except asyncio.CancelledError:
            # Worker is being cancelled mid-execution (shutdown/pause):
            # return the task to the queue for redelivery, then re-raise.
            # The finally block removes the old processing entry.
            self.logger.info(
                f"Worker {worker_id}: Task {task['id']} cancelled mid-execution, requeueing."
            )
            try:
                await self.task_queue.requeue(
                    task, queue_name=self.queue_name, apply_backoff=False
                )
            except Exception as req_e:
                self.logger.error(
                    f"Worker {worker_id}: Failed to requeue cancelled task {task['id']}: {req_e} "
                    f"(it will be recovered from the processing queue on next startup)"
                )
                # Keep the processing entry so recovery can pick it up
                task_json = None
            raise
        except NON_RETRYABLE_ERRORS as e:
            # Deterministic failures (validation, missing handler):
            # retrying cannot succeed, move straight to DLQ.
            error_msg = f"Non-retryable error: {e}"
            self.logger.error(
                f"Worker {worker_id}: Task {task['id']} failed with non-retryable error: {e}"
            )
            if self.record_metric_callback:
                await self.record_metric_callback(self.queue_name, "failed")
            if self.enable_dlq and self.move_to_dlq_callback:
                await self.move_to_dlq_callback(task, self.queue_name, error_msg)
            await self.task_queue.clear_delivery_attempts(self.queue_name, task["id"])
        except asyncio.TimeoutError:
            self.logger.error(
                f"Worker {worker_id}: Task {task['id']} exceeded timeout of {timeout} seconds."
            )
            if task["retry_count"] < self.retry_limit:
                task["retry_count"] += 1
                try:
                    await self._requeue_task(
                        task, "timeout", on_task_requeued
                    )
                    self.logger.info(
                        f"Worker {worker_id}: Requeued task {task['id']} due to timeout (retry {task['retry_count']})"
                    )
                except TaskRequeueError as re:
                    # Requeue failed: keep the processing entry for recovery
                    # instead of dropping the task (V4).
                    keep_in_processing = True
                    self.logger.error(
                        f"Worker {worker_id}: Failed to requeue task {task['id']}: {re} "
                        f"(kept in processing for recovery)"
                    )
            else:
                error_msg = f"Task exceeded timeout of {timeout}s after {self.retry_limit} retries"
                self.logger.error(f"Worker {worker_id}: Task {task['id']} {error_msg}")
                # Record failure metric
                if self.record_metric_callback:
                    await self.record_metric_callback(self.queue_name, "failed")
                if self.enable_dlq and self.move_to_dlq_callback:
                    await self.move_to_dlq_callback(task, self.queue_name, error_msg)
                await self.task_queue.clear_delivery_attempts(self.queue_name, task["id"])
        except _TaskRetryRequested:
            if task["retry_count"] < self.retry_limit:
                task["retry_count"] += 1
                try:
                    await self._requeue_task(
                        task, "task_outcome_retry", on_task_requeued
                    )
                except TaskRequeueError as re:
                    keep_in_processing = True
                    self.logger.error(
                        f"Worker {worker_id}: Failed to requeue task {task['id']}: {re} "
                        f"(kept in processing for recovery)"
                    )
            else:
                error_msg = (
                    f"Task requested retry after {self.retry_limit} retries"
                )
                if self.record_metric_callback:
                    await self.record_metric_callback(self.queue_name, "failed")
                if self.enable_dlq and self.move_to_dlq_callback:
                    await self.move_to_dlq_callback(
                        task, self.queue_name, error_msg
                    )
                await self.task_queue.clear_delivery_attempts(
                    self.queue_name, task["id"]
                )
        except Exception as e:
            self.logger.exception(
                f"Worker {worker_id}: Error executing task {task['id']}: {e}"
            )
            if task["retry_count"] < self.retry_limit:
                task["retry_count"] += 1
                try:
                    await self._requeue_task(
                        task, "exception", on_task_requeued
                    )
                    self.logger.info(
                        f"Worker {worker_id}: Requeued task {task['id']} (retry {task['retry_count']})"
                    )
                except TaskRequeueError as re:
                    # Requeue failed: keep the processing entry for recovery
                    # instead of dropping the task (V4).
                    keep_in_processing = True
                    self.logger.error(
                        f"Worker {worker_id}: Failed to requeue task {task['id']}: {re} "
                        f"(kept in processing for recovery)"
                    )
            else:
                error_msg = str(e) if e else "Unknown error"
                self.logger.error(
                    f"Worker {worker_id}: Task {task['id']} failed after {self.retry_limit} retries. Error: {error_msg}"
                )
                # Record failure metric
                if self.record_metric_callback:
                    await self.record_metric_callback(self.queue_name, "failed")
                if self.enable_dlq and self.move_to_dlq_callback:
                    await self.move_to_dlq_callback(task, self.queue_name, error_msg)
                await self.task_queue.clear_delivery_attempts(self.queue_name, task["id"])
        finally:
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                await asyncio.gather(heartbeat_task, return_exceptions=True)
                await self.task_queue.clear_heartbeat(self.queue_name, task["id"])
            _current_worker_queue.reset(ctx_token)
            self._active_tasks -= 1
            try:
                # Use the task_json saved BEFORE any requeue() call (requeue
                # pops "_task_json" from the dict), so the old processing
                # entry is removed even after a retry was scheduled.
                # Note: use self.queue_name (worker's queue), not queue_name (task's name)
                # keep_in_processing means a requeue failed and we deliberately
                # leave the entry for startup recovery (V4).
                if task_json and not keep_in_processing:
                    await self.task_queue.mark_completed(task_json, self.queue_name)
                    self.logger.info(
                        f"Worker {worker_id}: Task {task['id']} removed from processing queue."
                    )
            except Exception as e:
                # Do NOT requeue here: the task either completed successfully,
                # was already requeued for retry, or sits in the DLQ. A stale
                # processing entry is recovered (at most once) on next startup,
                # which is preferable to actively creating a duplicate now.
                self.logger.exception(
                    f"Worker {worker_id}: Failed to remove task {task['id']} from processing queue: {e}"
                )

    async def _heartbeat_loop(self, task_id: str, interval: float) -> None:
        try:
            while True:
                await self.task_queue.set_heartbeat(self.queue_name, task_id)
                await asyncio.sleep(interval)
        except asyncio.CancelledError:
            return


# ============================
# ScheduledTask Class
# ============================


class ScheduledTask:
    def __init__(
        self,
        func: Callable,
        interval: Optional[int] = None,
        cron_expression: Optional[str] = None,
        logger: Optional[logging.Logger] = None,
        max_runtime: Optional[float] = None,
    ):
        if max_runtime is not None and max_runtime <= 0:
            raise ValueError("max_runtime must be > 0 or None")
        self.func = func
        self.interval = interval
        self.cron_expression = cron_expression
        self.max_runtime = max_runtime
        self.last_run = None
        self.next_run = self._get_next_run()
        self.is_running = False
        self.logger = logger or logging.getLogger("ScheduledTask")
        self._detached_tasks: set = set()

    def _get_next_run(self) -> datetime:
        now = datetime.now()
        if self.interval is not None:
            return now + timedelta(seconds=self.interval)
        elif self.cron_expression is not None:
            cron = croniter(self.cron_expression, now)
            return cron.get_next(datetime)
        else:
            raise ValueError("Either interval or cron_expression must be set")

    async def run(self):
        if self.is_running:
            return
        self.is_running = True
        # Schedule the next run from the TRIGGER time, not from completion:
        # otherwise a 50s task with interval=60 effectively runs every ~110s
        # (interval drift). Overlap is still prevented by is_running.
        self.last_run = datetime.now()
        self.next_run = self._get_next_run()
        started = time.monotonic()
        try:
            if self.max_runtime is None:
                await self.func()
            else:
                await self._run_with_max_runtime(started)
        except Exception as e:
            self.logger.exception(f"Error in scheduled task {self.func.__name__}: {e}")
        finally:
            # Always clear so the next tick can fire even after a timeout.
            self.is_running = False

    async def _run_with_max_runtime(self, started: float) -> None:
        """Cancel a scheduled invocation that exceeds max_runtime.

        Uses a short grace period (like Worker._run_with_timeout) so an
        uncooperative coroutine cannot pin is_running forever. The still-
        running task is detached; is_running is cleared by run()'s finally.
        """
        coro_task = asyncio.ensure_future(self.func())
        done, _ = await asyncio.wait({coro_task}, timeout=self.max_runtime)
        if coro_task in done:
            # Propagate result/exception from the completed invocation.
            coro_task.result()
            return

        coro_task.cancel()
        await asyncio.wait({coro_task}, timeout=1.0)
        duration = time.monotonic() - started
        self.logger.warning(
            "Scheduled task '%s' exceeded max_runtime=%.3fs "
            "(ran %.3fs); cancelled so the next tick can run",
            self.func.__name__,
            self.max_runtime,
            duration,
        )
        if not coro_task.done():
            # Detach: keep a strong ref so the task is not GC'd mid-flight.
            self._detached_tasks.add(coro_task)
            coro_task.add_done_callback(self._detached_tasks.discard)

    def should_run(self) -> bool:
        return datetime.now() >= self.next_run and not self.is_running


# ============================
# mTask Class
# ============================


class mTask:
    def __init__(
        self,
        redis_url: str = "redis://localhost:6379",
        retry_limit: int = 3,
        log_level: int = logging.INFO,
        enable_logging: bool = True,
        shutdown_timeout: int = 30,
        enable_dlq: bool = True,
        max_task_size: int = 1024 * 1024,
        # New optional Redis parameters
        redis_operation_timeout: float = 5.0,
        redis_connect_timeout: float = 10.0,
        redis_max_connections: int = 50,
        redis_health_check_interval: int = 30,
        worker_queues: Optional[List[str]] = None,
        max_inflight: Optional[int] = None,
        fair_inflight: bool = False,
        max_inflight_per_queue: Optional[Any] = None,
        dlq_index_fields: Optional[List[str]] = None,
        promote_interval: float = 0.5,
    ):
        # Validate parameters
        if retry_limit < 0:
            raise ValueError("retry_limit must be >= 0")
        if shutdown_timeout <= 0:
            raise ValueError("shutdown_timeout must be > 0")
        if max_task_size <= 0:
            raise ValueError("max_task_size must be > 0")
        if not redis_url or not isinstance(redis_url, str):
            raise ValueError("redis_url must be a non-empty string")
        if redis_operation_timeout <= 0:
            raise ValueError("redis_operation_timeout must be > 0")
        if redis_connect_timeout <= 0:
            raise ValueError("redis_connect_timeout must be > 0")
        if redis_max_connections <= 0:
            raise ValueError("redis_max_connections must be > 0")
        if max_inflight is not None and max_inflight <= 0:
            raise ValueError("max_inflight must be > 0 or None")
        if max_inflight_per_queue is not None:
            if isinstance(max_inflight_per_queue, int):
                if max_inflight_per_queue <= 0:
                    raise ValueError(
                        "max_inflight_per_queue must be > 0 or None"
                    )
            elif isinstance(max_inflight_per_queue, dict):
                if any(
                    not isinstance(v, int) or v <= 0
                    for v in max_inflight_per_queue.values()
                ):
                    raise ValueError(
                        "max_inflight_per_queue values must be > 0"
                    )
            else:
                raise ValueError(
                    "max_inflight_per_queue must be an int, dict, or None"
                )
        if dlq_index_fields is not None and (
            not isinstance(dlq_index_fields, list)
            or any(not isinstance(f, str) or not f for f in dlq_index_fields)
        ):
            raise ValueError("dlq_index_fields must be a list of non-empty strings")
        if promote_interval <= 0:
            raise ValueError("promote_interval must be > 0")

        if worker_queues is None:
            raw_queues = os.environ.get("MTASK_WORKER_QUEUES", "").strip()
            worker_queues = (
                [q.strip() for q in raw_queues.split(",") if q.strip()]
                if raw_queues
                else None
            )
        
        # Store Redis parameters for TaskQueue creation
        self._redis_url = redis_url
        self._redis_operation_timeout = redis_operation_timeout
        self._redis_connect_timeout = redis_connect_timeout
        self._redis_max_connections = redis_max_connections
        self._redis_health_check_interval = redis_health_check_interval
        self.worker_queues = worker_queues
        self.max_inflight = max_inflight
        self.fair_inflight = bool(fair_inflight)
        self.max_inflight_per_queue = max_inflight_per_queue
        self.dlq_index_fields = list(dict.fromkeys(dlq_index_fields or []))
        self._global_inflight = 0
        self._queue_inflight: Dict[str, int] = {}
        self._admission_waiters: Any = deque()
        
        self.task_queue = TaskQueue(
            redis_url=redis_url,
            operation_timeout=redis_operation_timeout,
            connect_timeout=redis_connect_timeout,
            max_connections=redis_max_connections,
            health_check_interval=redis_health_check_interval,
        )
        self.task_queue._promote_interval = promote_interval
        self.task_registry: Dict[str, Dict[str, Any]] = {}
        self.workers: Dict[str, Worker] = {}
        self.scheduled_tasks: List[ScheduledTask] = []
        self.retry_limit = retry_limit
        self.queue_status: Dict[str, str] = {}
        self.shutdown_timeout = shutdown_timeout
        self.enable_dlq = enable_dlq
        self.max_task_size = max_task_size
        self._is_shutting_down = False
        self._shutdown_complete_event: Optional[asyncio.Event] = None
        self._shutdown_stats: Dict[str, Any] = {
            "started_at": None,
            "completed_at": None,
            "duration": None,
            "workers": 0,
            "inflight_at_start": 0,
        }
        self._metrics: Dict[str, Dict[str, Any]] = {}
        self._initialize_metrics()

        # Internal service tasks and references to fire-and-forget tasks
        # (keeping references prevents GC and lets us observe exceptions)
        self._monitor_task: Optional[asyncio.Task] = None
        self._scheduler_task: Optional[asyncio.Task] = None
        self._promote_task: Optional[asyncio.Task] = None
        self._background_tasks: set = set()

        # Locks are created lazily inside the running event loop:
        # on Python 3.8/3.9 asyncio.Lock() binds to the loop at creation
        # time, which breaks when mTask is instantiated at module level.
        self._task_registry_lock: Optional[asyncio.Lock] = None
        self._queue_status_lock: Optional[asyncio.Lock] = None
        self._metrics_lock: Optional[asyncio.Lock] = None

        self.logger = logging.getLogger("mTask")
        if enable_logging:
            self.logger.setLevel(log_level)
            if not self.logger.handlers:
                handler = logging.StreamHandler()
                formatter = logging.Formatter(
                    "%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S"
                )
                handler.setFormatter(formatter)
                self.logger.addHandler(handler)
        else:
            self.logger.disabled = True

        self.logger.debug("Initialized mTask instance.")
        self._initialize_status_report_task()

    @property
    def task_registry_lock(self) -> asyncio.Lock:
        if self._task_registry_lock is None:
            self._task_registry_lock = asyncio.Lock()
        return self._task_registry_lock

    @property
    def queue_status_lock(self) -> asyncio.Lock:
        if self._queue_status_lock is None:
            self._queue_status_lock = asyncio.Lock()
        return self._queue_status_lock

    @property
    def metrics_lock(self) -> asyncio.Lock:
        if self._metrics_lock is None:
            self._metrics_lock = asyncio.Lock()
        return self._metrics_lock

    @property
    def is_shutting_down(self) -> bool:
        """Whether shutdown has started."""
        return self._is_shutting_down

    def _shutdown_event(self) -> asyncio.Event:
        if self._shutdown_complete_event is None:
            self._shutdown_complete_event = asyncio.Event()
        return self._shutdown_complete_event

    async def wait_shutdown_complete(
        self, timeout: Optional[float] = None
    ) -> bool:
        """Wait for shutdown completion; return False on timeout."""
        event = self._shutdown_event()
        try:
            if timeout is None:
                await event.wait()
            else:
                await asyncio.wait_for(event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def get_shutdown_stats(self) -> Dict[str, Any]:
        """Return a snapshot of the latest shutdown lifecycle."""
        return dict(self._shutdown_stats)

    @property
    def shutdown_stats(self) -> Dict[str, Any]:
        """Property form of get_shutdown_stats()."""
        return self.get_shutdown_stats()

    def _queue_inflight_limit(self, queue_name: Optional[str]) -> Optional[int]:
        if queue_name is None or self.max_inflight_per_queue is None:
            return None
        if isinstance(self.max_inflight_per_queue, dict):
            return self.max_inflight_per_queue.get(queue_name)
        return self.max_inflight_per_queue

    def _can_admit(self, queue_name: Optional[str]) -> bool:
        if (
            self.max_inflight is not None
            and self._global_inflight >= self.max_inflight
        ):
            return False
        queue_limit = self._queue_inflight_limit(queue_name)
        if (
            queue_limit is not None
            and self._queue_inflight.get(queue_name or "", 0) >= queue_limit
        ):
            return False
        return True

    def try_acquire(self, queue_name: Optional[str] = None) -> bool:
        """Non-blocking legacy admission API."""
        if not self._can_admit(queue_name):
            return False
        self._global_inflight += 1
        if queue_name is not None:
            self._queue_inflight[queue_name] = (
                self._queue_inflight.get(queue_name, 0) + 1
            )
        return True

    async def acquire(self, queue_name: str) -> None:
        """Acquire global/per-queue admission, optionally in FIFO order."""
        limited = (
            self.max_inflight is not None
            or self.max_inflight_per_queue is not None
        )
        if not limited:
            return
        if not self.fair_inflight:
            while not self.try_acquire(queue_name):
                await asyncio.sleep(0.05)
            return

        loop = asyncio.get_running_loop()
        waiter = loop.create_future()
        entry = (queue_name, waiter)
        self._admission_waiters.append(entry)
        self._grant_admission_waiters()
        try:
            await waiter
        except asyncio.CancelledError:
            try:
                self._admission_waiters.remove(entry)
            except ValueError:
                # Already granted: return the reservation.
                if waiter.done() and not waiter.cancelled():
                    self.release(queue_name)
            raise

    def _grant_admission_waiters(self) -> None:
        if not self._admission_waiters:
            return
        checked_without_grant = 0
        while self._admission_waiters:
            queue_name, waiter = self._admission_waiters[0]
            if waiter.cancelled():
                self._admission_waiters.popleft()
                continue
            if self._can_admit(queue_name):
                self._admission_waiters.popleft()
                self.try_acquire(queue_name)
                waiter.set_result(True)
                checked_without_grant = 0
                continue
            self._admission_waiters.rotate(-1)
            checked_without_grant += 1
            if checked_without_grant >= len(self._admission_waiters):
                break

    def release(self, queue_name: Optional[str] = None) -> None:
        if self.max_inflight is None and self.max_inflight_per_queue is None:
            return
        self._global_inflight = max(0, self._global_inflight - 1)
        if queue_name is not None:
            current = self._queue_inflight.get(queue_name, 0)
            if current <= 1:
                self._queue_inflight.pop(queue_name, None)
            else:
                self._queue_inflight[queue_name] = current - 1
        if self.fair_inflight:
            self._grant_admission_waiters()

    def _owned_queue_names(self) -> List[str]:
        names = list(self.task_registry.keys())
        if self.worker_queues is None:
            return names
        wanted = set(self.worker_queues)
        unknown = wanted - set(names)
        if unknown:
            raise ValueError(
                f"worker_queues contains unregistered queue(s): {sorted(unknown)}"
            )
        return [q for q in names if q in wanted]

    def _spawn_background(self, coro: Awaitable, name: str) -> asyncio.Task:
        """Create a background task, keep a reference and log its failure.

        asyncio only keeps weak references to tasks: without storing a
        reference a fire-and-forget task can be garbage collected mid-flight
        and its exception silently dropped.
        """
        task = asyncio.create_task(coro)
        self._background_tasks.add(task)

        def _on_done(t: asyncio.Task) -> None:
            self._background_tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                self.logger.error(
                    "Background task '%s' failed: %r", name, t.exception()
                )

        task.add_done_callback(_on_done)
        return task

    def _initialize_metrics(self):
        """Initialize metrics structure for all queues."""
        # Metrics will be populated lazily as queues are used
        pass
    
    async def _record_metric(self, queue_name: str, metric_type: str, value: Any = 1):
        """Record a metric for a specific queue."""
        async with self.metrics_lock:
            if queue_name not in self._metrics:
                self._metrics[queue_name] = {
                    "tasks_completed": 0,
                    "tasks_failed": 0,
                    "tasks_requeued": 0,
                    "tasks_discarded": 0,
                    "total_execution_time": 0.0,
                    "task_count": 0,
                    "last_updated": datetime.now(timezone.utc).isoformat(),
                }
            
            if metric_type == "completed":
                self._metrics[queue_name]["tasks_completed"] += 1
            elif metric_type == "failed":
                self._metrics[queue_name]["tasks_failed"] += 1
            elif metric_type == "requeued":
                self._metrics[queue_name]["tasks_requeued"] += 1
            elif metric_type == "discarded":
                self._metrics[queue_name]["tasks_discarded"] += 1
            elif metric_type == "execution_time":
                self._metrics[queue_name]["total_execution_time"] += value
                self._metrics[queue_name]["task_count"] += 1
            
            self._metrics[queue_name]["last_updated"] = datetime.now(timezone.utc).isoformat()
    
    async def get_metrics(self, queue_name: Optional[str] = None) -> Dict[str, Any]:
        """Get metrics for a specific queue or all queues."""
        async with self.metrics_lock:
            if queue_name:
                metrics = self._metrics.get(queue_name, {})
                if metrics and metrics.get("task_count", 0) > 0:
                    metrics["avg_execution_time"] = (
                        metrics["total_execution_time"] / metrics["task_count"]
                    )
                return metrics
            else:
                # Return metrics for all queues
                result = {}
                for qname, metrics in self._metrics.items():
                    result[qname] = metrics.copy()
                    if metrics.get("task_count", 0) > 0:
                        result[qname]["avg_execution_time"] = (
                            metrics["total_execution_time"] / metrics["task_count"]
                        )
                return result

    async def get_queue_depth(self, queue_name: str) -> int:
        """Ready work waiting in the queue (main + priority + delayed)."""
        return await self.task_queue.get_queue_depth(queue_name)

    async def get_processing_count(self, queue_name: str) -> int:
        return await self.task_queue.get_processing_task_count(queue_name)

    def get_inflight_count(self) -> int:
        return sum(w._active_tasks for w in self.workers.values())

    async def get_worker_stats(self) -> Dict[str, Dict[str, Any]]:
        """Per-queue snapshot: concurrency, inflight, paused, depth."""
        stats: Dict[str, Dict[str, Any]] = {}
        for queue_name in self.task_registry:
            worker = self.workers.get(queue_name)
            status = await self._get_queue_status(queue_name)
            stats[queue_name] = {
                "concurrency": self.task_registry[queue_name].get("concurrency", 1),
                "inflight": worker._active_tasks if worker else 0,
                "paused": status == "Paused",
                "owned": queue_name in self.workers,
                "depth": await self.get_queue_depth(queue_name),
                "processing": await self.get_processing_count(queue_name),
                "admitted": self._queue_inflight.get(queue_name, 0),
            }
        return stats

    async def get_stats(self) -> Dict[str, Any]:
        """Combined runtime snapshot for health endpoints."""
        return {
            "is_shutting_down": self.is_shutting_down,
            "inflight": self.get_inflight_count(),
            "admitted": self._global_inflight,
            "workers": await self.get_worker_stats(),
            "metrics": await self.get_metrics(),
            "shutdown": self.get_shutdown_stats(),
        }

    def _initialize_status_report_task(self):
        @self.interval(seconds=300)
        async def status_report_task():
            if not self.task_registry:
                self.logger.info("No queues registered.")
                return

            report_data = []
            queue_names = list(self.task_registry.keys())

            for queue_name in queue_names:
                task_info = self.task_registry.get(queue_name, {})
                concurrency = task_info.get("concurrency", 1)
                status = await self._get_queue_status(queue_name)

                queue_length = await self.task_queue.get_task_count(queue_name)
                processing_length = await self.task_queue.get_processing_task_count(
                    queue_name
                )
                
                # Get metrics
                metrics = await self.get_metrics(queue_name)
                completed = metrics.get("tasks_completed", 0)
                failed = metrics.get("tasks_failed", 0)
                avg_time = metrics.get("avg_execution_time", 0)

                report_data.append(
                    {
                        "Queue Name": queue_name,
                        "Concurrency": concurrency,
                        "Queue": queue_length,
                        "Processing": processing_length,
                        "Completed": completed,
                        "Failed": failed,
                        "Avg Time (s)": f"{avg_time:.2f}" if avg_time else "N/A",
                        "Status": status,
                    }
                )

            table = self._format_table(report_data)
            self.logger.info(
                f"\n\t=== Queue Status Report ===\n\n{table}\n\n\t============================\n"
            )

    def _format_table(self, data: List[Dict[str, Any]]) -> str:
        if not data:
            return "No data to display."

        headers = data[0].keys()
        column_widths = {header: len(header) for header in headers}
        for row in data:
            for header, value in row.items():
                column_widths[header] = max(column_widths[header], len(str(value)))

        header_row = " | ".join(
            f"{header:<{column_widths[header]}}" for header in headers
        )
        separator = "-+-".join("-" * column_widths[header] for header in headers)
        data_rows = "\n".join(
            " | ".join(
                f"{str(value):<{column_widths[header]}}"
                for header, value in row.items()
            )
            for row in data
        )
        table = f"{header_row}\n{separator}\n{data_rows}"
        return table

    def agent(
        self,
        queue_name: str = "default",
        concurrency: int = 1,
        timeout: Optional[int] = None,
        on_task_requeued: Optional[
            Callable[[Dict[str, Any], str], Awaitable[None]]
        ] = None,
        rate_limit: Optional[int] = None,
        heartbeat_interval: Optional[float] = None,
    ):
        """
        Decorator to define and register a task.

        Args:
            queue_name (str, optional): Redis queue name.
            concurrency (int, optional): Max concurrency.
            timeout (int, optional): Timeout in seconds.
            on_task_requeued (Callable, optional): Callback called when task is requeued (e.g. due to timeout).
            rate_limit (int, optional): Max task ENQUEUES per minute via the
                decorated wrapper (None for unlimited). Note: this limits the
                producer side, not worker execution rate, and does not apply
                to add_task().
            heartbeat_interval (float, optional): Seconds between Redis
                heartbeats while the handler runs. Stale heartbeats are
                reaped by the process watchdog (3x interval).
        """
        # Validate parameters
        if concurrency <= 0:
            raise ValueError("concurrency must be > 0")
        if timeout is not None and timeout <= 0:
            raise ValueError("timeout must be > 0 or None")
        if rate_limit is not None and rate_limit <= 0:
            raise ValueError("rate_limit must be > 0 or None")
        if heartbeat_interval is not None and heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be > 0 or None")
        if not queue_name or not isinstance(queue_name, str):
            raise ValueError("queue_name must be a non-empty string")

        def decorator(func: Callable):
            # Fail fast on signatures the worker cannot call
            if not inspect.iscoroutinefunction(func):
                raise ValueError(
                    f"Task function '{func.__name__}' for queue '{queue_name}' "
                    f"must be an async function"
                )
            # Resolve the pydantic-model parameter once at registration time
            # (V5): process_task reuses this instead of calling
            # inspect.signature() on every single task execution.
            model_param_name: Optional[str] = None
            model_class: Optional[type] = None
            for param_name, param in inspect.signature(func).parameters.items():
                if (
                    param.annotation
                    and inspect.isclass(param.annotation)
                    and issubclass(param.annotation, BaseModel)
                ):
                    if param.kind == inspect.Parameter.POSITIONAL_ONLY:
                        raise ValueError(
                            f"Model parameter '{param_name}' of task function "
                            f"'{func.__name__}' must be addressable by keyword "
                            f"(it is positional-only)"
                        )
                    if model_param_name is None:
                        model_param_name = param_name
                        model_class = param.annotation

            # Registration happens at startup, no concurrency issues
            self.task_registry[queue_name] = {
                "func": func,
                "concurrency": concurrency,
                "timeout": timeout,
                "on_task_requeued": on_task_requeued,
                "rate_limit": rate_limit,
                "heartbeat_interval": heartbeat_interval,
                "model_param_name": model_param_name,
                "model_class": model_class,
            }
            self.queue_status[queue_name] = "Running"

            @wraps(func)
            async def wrapper(*args, **kwargs):
                # Check rate limit if configured
                if rate_limit:
                    current_minute = int(time.time() / 60)
                    rate_key = f"rate_limit:{queue_name}:{current_minute}"
                    
                    try:
                        await self.task_queue.ensure_connected()
                        # INCR is atomic, so concurrent producers cannot
                        # slip past the limit (no GET-then-INCR race)
                        current_count = await asyncio.wait_for(
                            self.task_queue.redis.incr(rate_key),
                            timeout=self.task_queue.operation_timeout,
                        )
                        if current_count == 1:
                            # Fresh counter: set expiry (key is per-minute,
                            # 2 min TTL covers clock skew)
                            await asyncio.wait_for(
                                self.task_queue.redis.expire(rate_key, 120),
                                timeout=self.task_queue.operation_timeout,
                            )
                        
                        if current_count > rate_limit:
                            self.logger.warning(
                                f"Rate limit exceeded for queue '{queue_name}': {current_count}/{rate_limit} per minute"
                            )
                            raise mTaskError(
                                f"Rate limit exceeded for queue '{queue_name}': {current_count}/{rate_limit} per minute"
                            )
                    except Exception as e:
                        if isinstance(e, mTaskError):
                            raise
                        self.logger.error(f"Error checking rate limit: {e}")
                        # Continue if rate limit check fails (fail open)
                
                sig = inspect.signature(func)
                model = None
                for name, param in sig.parameters.items():
                    if (
                        param.annotation
                        and inspect.isclass(param.annotation)
                        and issubclass(param.annotation, BaseModel)
                    ):
                        model = param.annotation
                        break

                if model:
                    try:
                        data = model(**kwargs).model_dump()
                    except Exception as e:
                        self.logger.error(f"Error parsing data with model {model}: {e}")
                        raise

                    try:
                        task_id = await self.task_queue.enqueue(
                            queue_name=queue_name,
                            kwargs=data,
                            priority=0,
                            max_task_size=self.max_task_size,
                        )
                        self.logger.info(
                            f"Task for queue '{queue_name}' enqueued with ID {task_id}"
                        )
                        return task_id
                    except TaskEnqueueError as e:
                        self.logger.error(f"Failed to enqueue task: {e}")
                        raise
                    except ValueError as e:
                        self.logger.error(f"Task validation failed: {e}")
                        raise
                else:
                    try:
                        task_id = await self.task_queue.enqueue(
                            queue_name=queue_name,
                            kwargs=kwargs,
                            priority=0,
                            max_task_size=self.max_task_size,
                        )
                        self.logger.info(
                            f"Task for queue '{queue_name}' enqueued with ID {task_id}"
                        )
                        return task_id
                    except TaskEnqueueError as e:
                        self.logger.error(f"Failed to enqueue task: {e}")
                        raise
                    except ValueError as e:
                        self.logger.error(f"Task validation failed: {e}")
                        raise

            return wrapper

        return decorator

    def interval(
        self,
        seconds: int = 60,
        max_runtime: Optional[float] = None,
    ):
        # Validate parameters
        if seconds <= 0:
            raise ValueError("seconds must be > 0")
        if max_runtime is not None and max_runtime <= 0:
            raise ValueError("max_runtime must be > 0 or None")

        def decorator(func: Callable):
            scheduled_task = ScheduledTask(
                func,
                interval=seconds,
                logger=self.logger,
                max_runtime=max_runtime,
            )
            self.scheduled_tasks.append(scheduled_task)
            self.logger.debug(
                f"Scheduled interval task '{func.__name__}' every {seconds} seconds"
                + (
                    f" (max_runtime={max_runtime}s)."
                    if max_runtime is not None
                    else "."
                )
            )
            return func

        return decorator

    def cron(
        self,
        cron_expression: str,
        max_runtime: Optional[float] = None,
    ):
        # Validate cron expression
        if not cron_expression or not isinstance(cron_expression, str):
            raise ValueError("cron_expression must be a non-empty string")
        if max_runtime is not None and max_runtime <= 0:
            raise ValueError("max_runtime must be > 0 or None")
        try:
            # Test if cron expression is valid
            croniter(cron_expression, datetime.now())
        except Exception as e:
            raise ValueError(f"Invalid cron expression: {e}")

        def decorator(func: Callable):
            scheduled_task = ScheduledTask(
                func,
                cron_expression=cron_expression,
                logger=self.logger,
                max_runtime=max_runtime,
            )
            self.scheduled_tasks.append(scheduled_task)
            self.logger.debug(
                f"Scheduled cron task '{func.__name__}' with cron expression "
                f"'{cron_expression}'"
                + (
                    f" (max_runtime={max_runtime}s)."
                    if max_runtime is not None
                    else "."
                )
            )
            return func

        return decorator

    async def add_task(
        self,
        queue_name: str,
        data_model: Any,
        priority: int = 0,
    ) -> str:
        if isinstance(data_model, BaseModel):
            data = data_model.model_dump()
        elif isinstance(data_model, dict):
            data = data_model
        else:
            self.logger.error("data_model must be a Pydantic model or a dictionary.")
            raise ValueError("data_model must be a Pydantic model or a dictionary.")

        try:
            task_id = await self.task_queue.enqueue(
                queue_name=queue_name,
                kwargs=data,
                priority=priority,
                max_task_size=self.max_task_size,
            )
            self.logger.info(
                f"Manual task enqueued in queue '{queue_name}' with ID {task_id} (priority={priority})"
            )
            return task_id
        except TaskEnqueueError as e:
            self.logger.error(f"Failed to enqueue manual task: {e}")
            raise

    async def _move_to_dlq(self, task: Dict[str, Any], queue_name: str, error: str):
        """Move a failed task to the Dead Letter Queue."""
        if not self.enable_dlq:
            self.logger.debug(f"DLQ disabled, task {task['id']} will not be moved to DLQ")
            return
        
        dlq_name = f"{queue_name}:dlq"
        # Strip internal fields: "_task_json" contains a full JSON copy of
        # the task and would double the DLQ entry size (and grow
        # exponentially across DLQ retry cycles)
        task.pop('_task_json', None)
        task.pop('start_time', None)
        task['error'] = error
        task['failed_at'] = datetime.now(timezone.utc).isoformat()
        task['status'] = 'failed'
        task_json = _dumps(task)
        
        try:
            await self.task_queue.ensure_connected()
            if self.dlq_index_fields and task.get("id"):
                pipe = self.task_queue.redis.pipeline(transaction=True)
                pipe.rpush(dlq_name, task_json)
                pipe.hset(
                    self._dlq_entries_key(queue_name), task["id"], task_json
                )
                for field, value in self._dlq_index_values(task):
                    pipe.sadd(
                        self._dlq_index_key(queue_name, field, value),
                        task["id"],
                    )
                await asyncio.wait_for(
                    pipe.execute(), timeout=self.task_queue.operation_timeout
                )
            else:
                await asyncio.wait_for(
                    self.task_queue.redis.rpush(dlq_name, task_json),
                    timeout=self.task_queue.operation_timeout,
                )
            self.logger.error(
                f"Task {task['id']} moved to DLQ '{dlq_name}' after {self.retry_limit} retries. Error: {error}"
            )
        except Exception as e:
            self.logger.exception(f"Failed to move task {task['id']} to DLQ: {e}")

    @staticmethod
    def _kwargs_match(task: Dict[str, Any], kwargs_match: Dict[str, Any]) -> bool:
        """True when task kwargs contain all key-value pairs from kwargs_match."""
        task_kwargs = task.get("kwargs")
        if not isinstance(task_kwargs, dict):
            return False
        return all(task_kwargs.get(k) == v for k, v in kwargs_match.items())

    @staticmethod
    def _dlq_entries_key(queue_name: str) -> str:
        return f"{queue_name}:dlq:entries"

    @staticmethod
    def _dlq_index_ready_key(queue_name: str) -> str:
        return f"{queue_name}:dlq:index:ready"

    @staticmethod
    def _dlq_index_key(queue_name: str, field: str, value: Any) -> str:
        encoded = _dumps(value)
        digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        return f"{queue_name}:dlq:index:{field}:{digest}"

    def _dlq_index_values(
        self, task: Dict[str, Any]
    ) -> List[Tuple[str, Any]]:
        kwargs = task.get("kwargs")
        if not isinstance(kwargs, dict):
            return []
        return [
            (field, kwargs[field])
            for field in self.dlq_index_fields
            if field in kwargs
        ]

    async def _remove_dlq_indexes(
        self, queue_name: str, task: Dict[str, Any]
    ) -> None:
        task_id = task.get("id")
        if not task_id or not self.dlq_index_fields:
            return
        pipe = self.task_queue.redis.pipeline(transaction=True)
        pipe.hdel(self._dlq_entries_key(queue_name), task_id)
        for field, value in self._dlq_index_values(task):
            pipe.srem(
                self._dlq_index_key(queue_name, field, value), task_id
            )
        await asyncio.wait_for(
            pipe.execute(), timeout=self.task_queue.operation_timeout
        )

    async def _iter_dlq_entries(
        self, queue_name: str
    ) -> AsyncIterator[Tuple[str, Optional[Dict[str, Any]]]]:
        """Yield (raw_json, parsed_task) for every entry in the DLQ list.

        parsed_task is None for poison / non-dict entries (same semantics as
        get_dlq_tasks for unparseable JSON).

        Reads the LIST in bounded LRANGE pages instead of a single
        unbounded ``LRANGE 0 -1``.
        """
        dlq_name = f"{queue_name}:dlq"
        await self.task_queue.ensure_connected()
        start = 0
        batch = _REDIS_LIST_SCAN_BATCH
        while True:
            tasks_json = await asyncio.wait_for(
                self.task_queue.redis.lrange(
                    dlq_name, start, start + batch - 1
                ),
                timeout=self.task_queue.operation_timeout,
            )
            if not tasks_json:
                break
            for task_json in tasks_json:
                try:
                    task = json.loads(task_json)
                except (json.JSONDecodeError, ValueError):
                    yield task_json, None
                    continue
                if isinstance(task, dict):
                    yield task_json, task
                else:
                    yield task_json, None
            if len(tasks_json) < batch:
                break
            start += batch

    async def _remove_dlq_raw(
        self,
        queue_name: str,
        task_json: str,
        task: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Remove one exact DLQ list element (LREM needs the original string)."""
        dlq_name = f"{queue_name}:dlq"
        pipe = self.task_queue.redis.pipeline(transaction=True)
        pipe.lrem(dlq_name, 0, task_json)
        if task is not None and task.get("id") and self.dlq_index_fields:
            pipe.hdel(self._dlq_entries_key(queue_name), task["id"])
            for field, value in self._dlq_index_values(task):
                pipe.srem(
                    self._dlq_index_key(queue_name, field, value), task["id"]
                )
        await asyncio.wait_for(
            pipe.execute(), timeout=self.task_queue.operation_timeout
        )

    async def get_dlq_tasks(self, queue_name: str) -> List[Dict[str, Any]]:
        """Get all tasks from the Dead Letter Queue for a specific queue."""
        dlq_name = f"{queue_name}:dlq"
        try:
            tasks = []
            async for task_json, task in self._iter_dlq_entries(queue_name):
                if task is not None:
                    tasks.append(task)
                else:
                    tasks.append(
                        {"id": None, "raw": task_json, "status": "failed"}
                    )
            return tasks
        except Exception as e:
            self.logger.exception(f"Failed to get DLQ tasks from '{dlq_name}': {e}")
            return []

    async def find_dlq_tasks(
        self,
        queue_name: str,
        *,
        kwargs_match: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        """Find DLQ entries whose task kwargs contain all pairs in kwargs_match.

        Useful when the worker receives a new task id but the same business
        payload (e.g. report_id) as a previously failed attempt still sitting
        in the DLQ. Poison / unparseable entries are skipped.
        """
        if not kwargs_match:
            raise ValueError("kwargs_match must be a non-empty dict")
        try:
            can_use_index = self.dlq_index_fields and all(
                field in self.dlq_index_fields for field in kwargs_match
            )
            index_ready = bool(
                can_use_index
                and await asyncio.wait_for(
                    self.task_queue.redis.exists(
                        self._dlq_index_ready_key(queue_name)
                    ),
                    timeout=self.task_queue.operation_timeout,
                )
            )
            if index_ready:
                list_count, indexed_count = await asyncio.gather(
                    asyncio.wait_for(
                        self.task_queue.redis.llen(f"{queue_name}:dlq"),
                        timeout=self.task_queue.operation_timeout,
                    ),
                    asyncio.wait_for(
                        self.task_queue.redis.hlen(
                            self._dlq_entries_key(queue_name)
                        ),
                        timeout=self.task_queue.operation_timeout,
                    ),
                )
                index_ready = int(list_count) == int(indexed_count)
            if index_ready:
                keys = [
                    self._dlq_index_key(queue_name, field, value)
                    for field, value in kwargs_match.items()
                ]
                ids = await asyncio.wait_for(
                    self.task_queue.redis.sinter(*keys),
                    timeout=self.task_queue.operation_timeout,
                )
                if not ids:
                    return []
                raw_entries = await asyncio.wait_for(
                    self.task_queue.redis.hmget(
                        self._dlq_entries_key(queue_name), *ids
                    ),
                    timeout=self.task_queue.operation_timeout,
                )
                matches = []
                for raw in raw_entries:
                    if raw is None:
                        continue
                    task = _loads(raw)
                    if isinstance(task, dict) and self._kwargs_match(
                        task, kwargs_match
                    ):
                        matches.append(task)
                return matches

            matches = []
            async for _raw, task in self._iter_dlq_entries(queue_name):
                if task is None:
                    continue
                if self._kwargs_match(task, kwargs_match):
                    matches.append(task)
            return matches
        except ValueError:
            raise
        except Exception as e:
            self.logger.exception(
                f"Failed to find DLQ tasks in '{queue_name}:dlq': {e}"
            )
            return []

    async def remove_dlq_tasks(
        self,
        queue_name: str,
        *,
        kwargs_match: Optional[Dict[str, Any]] = None,
        task_id: Optional[str] = None,
    ) -> int:
        """Remove entries from the DLQ without re-enqueueing them.

        Exactly one of kwargs_match or task_id must be provided:
        - kwargs_match: remove ALL entries whose kwargs contain every pair
          (typical agent use case: drop stale failures for the same report_id)
        - task_id: remove by the mtask task uuid stored in the DLQ entry
          (admin / logs use case)

        Returns the number of entries removed. Also clears delivery-attempt
        counters ({queue}:attempts) for each removed task id.
        """
        if (kwargs_match is None) == (task_id is None):
            raise ValueError("Exactly one of kwargs_match or task_id is required")
        if kwargs_match is not None and not kwargs_match:
            raise ValueError("kwargs_match must be a non-empty dict")

        removed = 0
        try:
            async for raw, task in self._iter_dlq_entries(queue_name):
                if task is None:
                    continue
                if task_id is not None:
                    if task.get("id") != task_id:
                        continue
                elif not self._kwargs_match(task, kwargs_match):
                    continue

                await self._remove_dlq_raw(queue_name, raw, task)
                tid = task.get("id")
                if tid:
                    await self.task_queue.clear_delivery_attempts(queue_name, tid)
                removed += 1

            if removed:
                self.logger.info(
                    f"Removed {removed} task(s) from DLQ '{queue_name}:dlq'"
                )
            return removed
        except ValueError:
            raise
        except Exception as e:
            self.logger.exception(
                f"Failed to remove tasks from DLQ '{queue_name}:dlq': {e}"
            )
            return removed

    async def retry_dlq_task(self, task_id: str, queue_name: str) -> bool:
        """Retry a task from the Dead Letter Queue by re-enqueueing it."""
        dlq_name = f"{queue_name}:dlq"
        try:
            async for task_json, task in self._iter_dlq_entries(queue_name):
                if task is None:
                    continue
                if task.get("id") != task_id:
                    continue

                # Reset task for retry and strip internal/stale fields
                task["retry_count"] = 0
                task["status"] = "pending"
                task.pop("error", None)
                task.pop("failed_at", None)
                task.pop("start_time", None)
                task.pop("_task_json", None)
                task.pop("retry_after", None)

                # Remove all DLQ representations and enqueue atomically.
                pipe = self.task_queue.redis.pipeline(transaction=True)
                pipe.lrem(dlq_name, 0, task_json)
                if self.dlq_index_fields:
                    pipe.hdel(self._dlq_entries_key(queue_name), task_id)
                    for field, value in self._dlq_index_values(task):
                        pipe.srem(
                            self._dlq_index_key(queue_name, field, value),
                            task_id,
                        )
                pipe.rpush(queue_name, _dumps(task))
                await asyncio.wait_for(
                    pipe.execute(), timeout=self.task_queue.operation_timeout
                )
                self.logger.info(
                    f"Task {task_id} moved from DLQ back to queue '{queue_name}'"
                )
                return True

            self.logger.warning(f"Task {task_id} not found in DLQ '{dlq_name}'")
            return False
        except Exception as e:
            self.logger.exception(f"Failed to retry DLQ task {task_id}: {e}")
            return False

    async def clear_dlq(self, queue_name: str) -> int:
        """Clear all tasks from the Dead Letter Queue for a specific queue."""
        dlq_name = f"{queue_name}:dlq"
        try:
            await self.task_queue.ensure_connected()
            count = await asyncio.wait_for(
                self.task_queue.redis.llen(dlq_name),
                timeout=self.task_queue.operation_timeout,
            )
            keys = [
                dlq_name,
                self._dlq_entries_key(queue_name),
                self._dlq_index_ready_key(queue_name),
            ]
            async for key in self.task_queue.redis.scan_iter(
                match=f"{queue_name}:dlq:index:*"
            ):
                keys.append(key)
            await asyncio.wait_for(
                self.task_queue.redis.delete(*keys),
                timeout=self.task_queue.operation_timeout,
            )
            if count > 0:
                self.logger.info(f"Cleared {count} tasks from DLQ '{dlq_name}'")
            return count
        except Exception as e:
            self.logger.exception(f"Failed to clear DLQ '{dlq_name}': {e}")
            return 0

    async def rebuild_dlq_index(self, queue_name: str) -> int:
        """Rebuild opt-in HASH/SET indexes from the backward-compatible LIST."""
        if not self.dlq_index_fields:
            return 0
        await self.task_queue.ensure_connected()
        keys = [self._dlq_entries_key(queue_name)]
        async for key in self.task_queue.redis.scan_iter(
            match=f"{queue_name}:dlq:index:*"
        ):
            keys.append(key)
        if keys:
            await asyncio.wait_for(
                self.task_queue.redis.delete(*keys),
                timeout=self.task_queue.operation_timeout,
            )

        count = 0
        pipe = self.task_queue.redis.pipeline(transaction=True)
        async for raw, task in self._iter_dlq_entries(queue_name):
            if task is None or not task.get("id"):
                continue
            task_id = task["id"]
            pipe.hset(self._dlq_entries_key(queue_name), task_id, raw)
            for field, value in self._dlq_index_values(task):
                pipe.sadd(
                    self._dlq_index_key(queue_name, field, value), task_id
                )
            count += 1
        if count:
            pipe.set(self._dlq_index_ready_key(queue_name), "1")
            await asyncio.wait_for(
                pipe.execute(), timeout=self.task_queue.operation_timeout
            )
        else:
            await self.task_queue.redis.set(
                self._dlq_index_ready_key(queue_name), "1"
            )
        return count

    async def rebuild_dlq_indexes(self, queue_name: str) -> int:
        """Backward-friendly plural alias for rebuild_dlq_index()."""
        return await self.rebuild_dlq_index(queue_name)

    def start_worker(self, queue_name: str):
        if queue_name in self.workers:
            self.logger.warning(f"Worker for queue '{queue_name}' is already running.")
            return

        task_info = self.task_registry.get(queue_name, {})
        concurrency = task_info.get("concurrency", 1)

        worker = Worker(
            task_queue=self.task_queue,
            task_registry=self.task_registry,
            task_registry_lock=self.task_registry_lock,
            retry_limit=self.retry_limit,
            queue_name=queue_name,
            concurrency=concurrency,
            logger=self.logger,
            enable_dlq=self.enable_dlq,
            move_to_dlq_callback=self._move_to_dlq,
            record_metric_callback=self._record_metric,
            inflight_gate=self,
        )
        self.workers[queue_name] = worker
        self._spawn_background(worker.start(), f"worker-start:{queue_name}")
        self.logger.debug(
            f"Started worker for queue '{queue_name}' with concurrency {concurrency}"
        )

    async def run_scheduled_tasks(self):
        while True:
            for task in self.scheduled_tasks:
                if task.should_run():
                    self._spawn_background(
                        task.run(), f"scheduled:{task.func.__name__}"
                    )
            await asyncio.sleep(1)

    async def connect_and_start_workers(
        self, *, workers: bool = True, scheduler: bool = True
    ):
        try:
            # Reuse the TaskQueue created in __init__ to avoid repeated connects/log spam
            # and duplicated health-check loops.
            self.task_queue.logger = self.logger
            await self.task_queue.connect()
        except RedisConnectionError as e:
            self.logger.error(f"Cannot start workers without Redis connection: {e}")
            raise

        if workers:
            queue_names = self._owned_queue_names()
            for queue_name in queue_names:
                await self.task_queue.recover_processing_tasks(queue_name)

            for queue_name in queue_names:
                self.start_worker(queue_name=queue_name)

            if self._promote_task is None or self._promote_task.done():
                self._promote_task = asyncio.create_task(self._delayed_promote_loop())

        if scheduler:
            self._scheduler_task = asyncio.create_task(self.run_scheduled_tasks())

    async def _delayed_promote_loop(self):
        """Promote delayed tasks and reap stale heartbeats for owned queues."""
        while True:
            try:
                await asyncio.sleep(self.task_queue._promote_interval)
                for queue_name in self._owned_queue_names():
                    try:
                        await self.task_queue.promote_delayed(queue_name)
                        await self._reap_stale_heartbeats(queue_name)
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        self.logger.debug(
                            f"Delayed promote/heartbeat for '{queue_name}': {e}"
                        )
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.logger.exception(f"Delayed promote loop error: {e}")
                await asyncio.sleep(1)

    async def _reap_stale_heartbeats(self, queue_name: str) -> None:
        info = self.task_registry.get(queue_name) or {}
        interval = info.get("heartbeat_interval")
        if not interval:
            return
        stale_after = float(interval) * 3
        heartbeats = await self.task_queue.get_heartbeats(queue_name)
        if not heartbeats:
            return
        now = time.time()
        stale_ids = {
            task_id
            for task_id, ts in heartbeats.items()
            if now - ts > stale_after
        }
        if not stale_ids:
            return

        processing_queue = f"{queue_name}:processing"
        # Collect matching processing entries via bounded LRANGE pages
        # (same semantics as a single snapshot scan, without unbounded reads
        # on every promote tick).
        to_reap: List[Tuple[str, Dict[str, Any], str]] = []
        start = 0
        batch = _REDIS_LIST_SCAN_BATCH
        while stale_ids:
            try:
                entries = await asyncio.wait_for(
                    self.task_queue.redis.lrange(
                        processing_queue, start, start + batch - 1
                    ),
                    timeout=self.task_queue.operation_timeout,
                )
            except Exception:
                return
            if not entries:
                break
            for task_json in entries:
                try:
                    task = _loads(task_json)
                except (json.JSONDecodeError, ValueError, TypeError):
                    continue
                if not isinstance(task, dict):
                    continue
                task_id = task.get("id")
                if task_id not in stale_ids:
                    continue
                to_reap.append((task_json, task, task_id))
                stale_ids.discard(task_id)
            if len(entries) < batch:
                break
            start += batch

        for task_json, task, task_id in to_reap:
            ts = heartbeats.get(task_id, now)
            self.logger.warning(
                f"Stale heartbeat for task {task_id} on '{queue_name}' "
                f"({now - ts:.0f}s); returning to queue"
            )
            try:
                removed = await self.task_queue.redis.lrem(
                    processing_queue, 1, task_json
                )
                if not removed:
                    continue
                task["_task_json"] = task_json
                try:
                    await self.task_queue.requeue(
                        task, queue_name=queue_name, apply_backoff=False
                    )
                except Exception:
                    # Preserve recoverability if the second half fails.
                    await self.task_queue.redis.rpush(
                        processing_queue, task_json
                    )
                    raise
                await self.task_queue.clear_heartbeat(queue_name, task_id)
                await self._record_metric(queue_name, "requeued")
                callback = info.get("on_task_requeued")
                if callback is not None:
                    self._spawn_requeue_callback(
                        callback, task, "stale_heartbeat"
                    )
            except Exception as e:
                self.logger.error(
                    f"Failed to requeue stale-heartbeat task {task_id}: {e}"
                )

    def _spawn_requeue_callback(
        self,
        callback: Callable,
        task: Dict[str, Any],
        reason: str,
    ) -> None:
        async def invoke() -> None:
            await callback(task, reason)

        self._spawn_background(
            invoke(), f"on-task-requeued:{task.get('id')}"
        )

    async def graceful_shutdown(self):
        """Perform graceful shutdown of all workers and disconnect from Redis."""
        if self._is_shutting_down:
            await self.wait_shutdown_complete()
            return
        
        self._is_shutting_down = True
        event = self._shutdown_event()
        started_monotonic = time.monotonic()
        self._shutdown_stats = {
            "started_at": datetime.now(timezone.utc).isoformat(),
            "completed_at": None,
            "duration": None,
            "workers": len(self.workers),
            "inflight_at_start": self.get_inflight_count(),
        }
        self.logger.info("Starting graceful shutdown...")

        try:
            # Stop internal services before workers/queues are torn down.
            service_tasks = (
                self._monitor_task,
                self._scheduler_task,
                self._promote_task,
            )
            for service_task in service_tasks:
                if service_task is not None and not service_task.done():
                    service_task.cancel()
            for service_task in service_tasks:
                if service_task is not None:
                    await asyncio.gather(
                        service_task, return_exceptions=True
                    )

            shutdown_tasks = []
            for queue_name, worker in list(self.workers.items()):
                self.logger.info(f"Stopping worker for queue '{queue_name}'...")
                shutdown_tasks.append(
                    worker.stop(
                        graceful=True, timeout=self.shutdown_timeout
                    )
                )
            if shutdown_tasks:
                await asyncio.gather(*shutdown_tasks, return_exceptions=True)

            await self.task_queue.disconnect()
            self.logger.info("Graceful shutdown completed.")
        finally:
            self._shutdown_stats["completed_at"] = datetime.now(
                timezone.utc
            ).isoformat()
            self._shutdown_stats["duration"] = (
                time.monotonic() - started_monotonic
            )
            event.set()

    async def shutdown(self) -> None:
        """Public, idempotent shutdown entry point."""
        await self.graceful_shutdown()

    async def run(self, *, workers: bool = True, scheduler: bool = True):
        try:
            await self.connect_and_start_workers(
                workers=workers, scheduler=scheduler
            )
        except mTaskError as e:
            self.logger.error(f"Failed to start mTask: {e}")
            return

        if workers:
            self._monitor_task = asyncio.create_task(self.monitor_queue_status())

        # Register signal handlers so SIGINT/SIGTERM trigger a real graceful
        # shutdown. Note: "except KeyboardInterrupt" inside a coroutine almost
        # never fires (asyncio delivers CancelledError instead), so signals
        # and CancelledError are the actual shutdown paths.
        shutdown_event = asyncio.Event()
        loop = asyncio.get_event_loop()
        registered_signals: List[Any] = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, shutdown_event.set)
                registered_signals.append(sig)
            except (NotImplementedError, RuntimeError):
                # Windows / non-main thread: signals not supported here
                pass

        self.logger.info("mTask is running. Press Ctrl+C to exit.")

        try:
            while not shutdown_event.is_set():
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=1)
                except asyncio.TimeoutError:
                    pass
                self._restart_failed_service_tasks()
            self.logger.info("Received shutdown signal...")
            await self.graceful_shutdown()
        except asyncio.CancelledError:
            # run() task was cancelled (e.g. asyncio.run teardown or
            # manager_task.cancel() in the host application)
            self.logger.info("Received cancellation, shutting down gracefully...")
            await self.graceful_shutdown()
            raise
        except KeyboardInterrupt:
            self.logger.info("Received shutdown signal (Ctrl+C)...")
            await self.graceful_shutdown()
        except Exception as e:
            self.logger.exception(f"Unexpected error: {e}")
            await self.graceful_shutdown()
        finally:
            for sig in registered_signals:
                try:
                    loop.remove_signal_handler(sig)
                except (NotImplementedError, RuntimeError):
                    pass

    def _restart_failed_service_tasks(self) -> None:
        """Restart internal service tasks (monitor, scheduler) if they died."""
        if self._is_shutting_down:
            return

        if (
            self._monitor_task is not None
            and self._monitor_task.done()
            and not self._monitor_task.cancelled()
            and self._monitor_task.exception() is not None
        ):
            self.logger.warning(
                "Monitor queue status task exited with error, restarting: %s",
                self._monitor_task.exception(),
            )
            self._monitor_task = asyncio.create_task(self.monitor_queue_status())

        if (
            self._scheduler_task is not None
            and self._scheduler_task.done()
            and not self._scheduler_task.cancelled()
            and self._scheduler_task.exception() is not None
        ):
            self.logger.warning(
                "Scheduled tasks runner exited with error, restarting: %s",
                self._scheduler_task.exception(),
            )
            self._scheduler_task = asyncio.create_task(self.run_scheduled_tasks())

        if (
            self._promote_task is not None
            and self._promote_task.done()
            and not self._promote_task.cancelled()
            and self._promote_task.exception() is not None
        ):
            self.logger.warning(
                "Delayed promote loop exited with error, restarting: %s",
                self._promote_task.exception(),
            )
            self._promote_task = asyncio.create_task(self._delayed_promote_loop())

    async def _get_queue_status(self, queue_name: str) -> str:
        status_key = f"queue_status:{queue_name}"
        try:
            await self.task_queue.ensure_connected()
            status = await asyncio.wait_for(
                self.task_queue.redis.get(status_key),
                timeout=self.task_queue.operation_timeout,
            )
            return status or "Running"
        except Exception as e:
            self.logger.error(f"Failed to get status for queue '{queue_name}': {e}")
            return "Unknown"

    async def _queue_is_already_paused(self, queue_name: str) -> bool:
        """Return True if this instance registered ``queue_name`` and it is paused.

        Pause removes the worker from ``self.workers``, so callers cannot use
        that map alone to distinguish "already paused" from "unknown queue".
        """
        if queue_name not in self.task_registry:
            return False
        if self.queue_status.get(queue_name) == "Paused":
            return True
        return await self._get_queue_status(queue_name) == "Paused"

    async def pause_queue(self, queue_name: str, duration: int):
        # Validate parameters
        if duration <= 0:
            raise ValueError("duration must be > 0")
        if not queue_name or not isinstance(queue_name, str):
            raise ValueError("queue_name must be a non-empty string")
        
        if queue_name not in self.workers:
            # _finalize_pause pops the worker, so a second pause_queue()
            # call must not treat an already-paused registered queue as
            # unknown. Genuinely unregistered names still raise.
            if await self._queue_is_already_paused(queue_name):
                self.logger.warning(f"Queue '{queue_name}' is already paused.")
                return
            self.logger.error(f"Queue '{queue_name}' not found.")
            raise mTaskError(f"Queue '{queue_name}' not found.")

        status_key = f"queue_status:{queue_name}"
        try:
            await self.task_queue.ensure_connected()
            current_status = await asyncio.wait_for(
                self.task_queue.redis.get(status_key),
                timeout=self.task_queue.operation_timeout,
            ) or "Running"
            if current_status == "Paused":
                self.logger.warning(f"Queue '{queue_name}' is already paused.")
                return

            await asyncio.wait_for(
                self.task_queue.redis.set(status_key, "Paused", ex=duration),
                timeout=self.task_queue.operation_timeout,
            )
        except mTaskError:
            raise
        except Exception as e:
            self.logger.exception(f"Failed to pause queue '{queue_name}': {e}")
            raise mTaskError(f"Failed to pause queue '{queue_name}': {e}") from e

        # Detect a re-entrant call: pause_queue() invoked from INSIDE a task
        # of the very worker we are about to stop. A synchronous graceful
        # stop would wait for the calling task itself (self-deadlock until
        # the shutdown timeout), so finalize the pause in a background task
        # instead — the caller can finish, then the worker stops cleanly.
        if _current_worker_queue.get() == queue_name:
            self.logger.info(
                f"pause_queue('{queue_name}') called from inside a task of the same "
                f"queue; finishing the pause in the background."
            )
            self._spawn_background(
                self._finalize_pause(queue_name, duration),
                f"pause-queue:{queue_name}",
            )
            return

        await self._finalize_pause(queue_name, duration)

    async def _finalize_pause(self, queue_name: str, duration: int):
        """Stop the worker for a paused queue and return its in-flight tasks."""
        try:
            worker = self.workers.pop(queue_name, None)
            if worker is not None:
                await worker.stop(graceful=True, timeout=self.shutdown_timeout)

            # Return tasks from the processing queue back to the main queue.
            # recover_processing_tasks uses an atomic RPOPLPUSH loop (and
            # handles the legacy Hash format), unlike the previous
            # LRANGE+LPUSH+DELETE which could drop concurrently added tasks.
            await self.task_queue.recover_processing_tasks(queue_name)

            async with self.queue_status_lock:
                self.queue_status[queue_name] = "Paused"
            self.logger.info(f"Queue '{queue_name}' paused for {duration} seconds.")
        except Exception as e:
            self.logger.exception(f"Failed to finalize pause of queue '{queue_name}': {e}")
            raise mTaskError(f"Failed to pause queue '{queue_name}': {e}") from e

    async def _refresh_queue_statuses(self) -> None:
        """Apply Redis pause/resume flags to local workers.

        Must iterate owned queues, not only live workers: pause pops the
        worker, and a sibling still running would otherwise hide the paused
        queue forever after the Redis TTL expires.
        """
        for queue_name in self._owned_queue_names():
            status_key = f"queue_status:{queue_name}"
            current_status = (
                await self.task_queue.redis.get(status_key) or "Running"
            )
            previous_status = self.queue_status.get(queue_name, "Running")

            if current_status != previous_status:
                if current_status == "Paused":
                    async with self.queue_status_lock:
                        self.queue_status[queue_name] = "Paused"
                    self.logger.info(f"Queue '{queue_name}' is paused.")
                    # pop() avoids a KeyError race with pause_queue /
                    # _finalize_pause removing the worker concurrently
                    worker = self.workers.pop(queue_name, None)
                    if worker is not None:
                        await worker.stop(
                            graceful=True, timeout=self.shutdown_timeout
                        )
                        # Return in-flight tasks so they are not stuck
                        # in processing for the whole pause duration
                        await self.task_queue.recover_processing_tasks(
                            queue_name
                        )
                elif current_status == "Running" or current_status is None:
                    async with self.queue_status_lock:
                        self.queue_status[queue_name] = "Running"
                    self.logger.info(f"Queue '{queue_name}' is resumed.")
                    self.start_worker(queue_name)

    async def monitor_queue_status(self):
        while True:
            try:
                await self.task_queue.ensure_connected()
            except RedisConnectionError:
                self.logger.warning("Monitor: Redis not connected, will retry after sleep.")
                await asyncio.sleep(5)
                continue

            try:
                await self._refresh_queue_statuses()
            except (RedisClientConnectionError, RedisConnectionError) as e:
                self.logger.warning(
                    "Monitor: Redis connection error while checking queue status: %s. "
                    "Will reconnect and retry.",
                    e,
                )
                self.task_queue._connection_healthy = False
                await asyncio.sleep(5)
                continue

            await asyncio.sleep(5)
