"""Regression tests for the bugs fixed in v0.3.0 and v0.3.1.

Each test references the finding it guards against (C1, C2, H2, M2, M3, M5,
and the v0.3.1 hardening items V1, V3, V4).
"""
import asyncio
import gc
import json

import pytest
from pydantic import BaseModel

from mtask import Worker, mTask, mTaskError


class PayloadModel(BaseModel):
    value: int


def make_worker(mtask: mTask, queue_name: str = "q", retry_limit: int = 3, concurrency: int = 1) -> Worker:
    return Worker(
        task_queue=mtask.task_queue,
        task_registry=mtask.task_registry,
        task_registry_lock=mtask.task_registry_lock,
        retry_limit=retry_limit,
        queue_name=queue_name,
        concurrency=concurrency,
        logger=mtask.logger,
        enable_dlq=True,
        move_to_dlq_callback=mtask._move_to_dlq,
        record_metric_callback=mtask._record_metric,
    )


def make_mtask(fake_redis) -> mTask:
    mtask = mTask(enable_logging=False)
    mtask.task_queue.redis = fake_redis
    mtask.task_queue._connection_healthy = True
    return mtask


@pytest.mark.asyncio
async def test_retry_does_not_leave_zombie_in_processing(fake_redis):
    """C1: a retried task must not leave its old entry in :processing."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q")
    async def failing_task(**kwargs):
        raise RuntimeError("boom")

    worker = make_worker(mtask)

    await mtask.task_queue.enqueue(queue_name="q", kwargs={"n": 1})
    task = await mtask.task_queue.dequeue(queue_name="q")
    assert await fake_redis.llen("q:processing") == 1

    await worker.process_task(task, worker_id=1)

    # The retry copy is parked in the delayed zset...
    assert await fake_redis.zcard("q:delayed") == 1
    # ...and the old entry is GONE from the processing list (was the C1 bug:
    # requeue() popped "_task_json" so the finally block could not LREM it)
    assert await fake_redis.llen("q:processing") == 0


@pytest.mark.asyncio
async def test_stop_cancels_worker_loops_and_requeues_inflight_task(fake_redis):
    """C2: stop() must actually cancel _worker_loop tasks (not just monitors)
    and the in-flight task must be returned to the queue."""
    mtask = make_mtask(fake_redis)
    started = asyncio.Event()

    @mtask.agent(queue_name="q")
    async def slow_task(**kwargs):
        started.set()
        await asyncio.sleep(30)

    worker = make_worker(mtask)

    task_id = await mtask.task_queue.enqueue(queue_name="q", kwargs={"n": 1})
    await worker.start()
    await asyncio.wait_for(started.wait(), timeout=5)

    # Force stop while the task is mid-execution
    await worker.stop(graceful=False)

    # Worker loop tasks are really finished (before the fix the inner
    # _worker_loop kept running after "Workers stopped")
    assert worker._workers == []
    assert worker._active_tasks == 0

    # The in-flight task was requeued and the processing entry removed
    main_queue = await fake_redis.lrange("q", 0, -1)
    assert len(main_queue) == 1
    assert json.loads(main_queue[0])["id"] == task_id
    assert await fake_redis.llen("q:processing") == 0


@pytest.mark.asyncio
async def test_cancelling_run_triggers_graceful_shutdown(fake_redis):
    """C3: cancelling run() (asyncio.run teardown, manager_task.cancel())
    must execute graceful_shutdown instead of dying silently."""
    mtask = make_mtask(fake_redis)

    async def fake_connect():
        mtask.task_queue._connection_healthy = True

    mtask.task_queue.connect = fake_connect

    run_task = asyncio.create_task(mtask.run())
    await asyncio.sleep(0.3)
    assert mtask._is_shutting_down is False

    run_task.cancel()
    await asyncio.gather(run_task, return_exceptions=True)

    assert mtask._is_shutting_down is True


@pytest.mark.asyncio
async def test_model_parameter_with_custom_name(fake_redis):
    """H2: the model argument must be passed using the actual parameter name
    from the function signature (previously hardcoded to `data`)."""
    mtask = make_mtask(fake_redis)
    received = {}

    @mtask.agent(queue_name="q")
    async def handler(payload: PayloadModel):
        received["payload"] = payload

    worker = make_worker(mtask)

    await mtask.task_queue.enqueue(queue_name="q", kwargs={"value": 42})
    task = await mtask.task_queue.dequeue(queue_name="q")
    await worker.process_task(task, worker_id=1)

    assert received["payload"] == PayloadModel(value=42)
    # No retries, nothing in DLQ
    assert await fake_redis.zcard("q:delayed") == 0
    assert await fake_redis.llen("q:dlq") == 0


@pytest.mark.asyncio
async def test_dlq_entry_has_no_internal_fields(fake_redis):
    """M2: DLQ entries must not contain the nested `_task_json` copy
    (it doubled the entry size on every DLQ cycle)."""
    mtask = make_mtask(fake_redis)

    task = {
        "id": "t-1",
        "name": "q",
        "kwargs": {"n": 1},
        "status": "processing",
        "retry_count": 3,
        "start_time": 123.0,
        "_task_json": json.dumps({"id": "t-1", "huge": "copy"}),
    }
    await mtask._move_to_dlq(task, "q", "boom")

    entry = json.loads((await fake_redis.lrange("q:dlq", 0, -1))[0])
    assert "_task_json" not in entry
    assert "start_time" not in entry
    assert entry["error"] == "boom"


@pytest.mark.asyncio
async def test_validation_error_goes_straight_to_dlq(fake_redis):
    """M3: deterministic failures (pydantic ValidationError) must not be
    retried — they go straight to the DLQ with retry_count untouched."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q")
    async def handler(payload: PayloadModel):
        pass

    worker = make_worker(mtask)

    # "value" cannot be parsed as int -> ValidationError inside the worker
    await mtask.task_queue.enqueue(queue_name="q", kwargs={"value": "not-an-int"})
    task = await mtask.task_queue.dequeue(queue_name="q")
    await worker.process_task(task, worker_id=1)

    # Straight to DLQ: no retry copies anywhere
    dlq = await fake_redis.lrange("q:dlq", 0, -1)
    assert len(dlq) == 1
    dlq_task = json.loads(dlq[0])
    assert dlq_task["retry_count"] == 0
    assert "Non-retryable" in dlq_task["error"]
    assert await fake_redis.zcard("q:delayed") == 0
    assert await fake_redis.llen("q") == 0
    assert await fake_redis.llen("q:processing") == 0


@pytest.mark.asyncio
async def test_rate_limit_under_concurrency(fake_redis):
    """M5: the rate limiter must hold under concurrent producers
    (previously GET-then-INCR allowed everyone past the limit)."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q", rate_limit=2)
    async def producer(value: int):
        pass

    results = await asyncio.gather(
        *(producer(value=i) for i in range(6)), return_exceptions=True
    )

    succeeded = [r for r in results if isinstance(r, str)]
    limited = [r for r in results if isinstance(r, mTaskError)]
    assert len(succeeded) == 2
    assert len(limited) == 4


@pytest.mark.asyncio
async def test_unserializable_kwargs_raise_enqueue_error(fake_redis):
    """M9: non-JSON-serializable kwargs raise TaskEnqueueError, not a bare
    TypeError escaping from json.dumps."""
    from mtask import TaskEnqueueError

    mtask = make_mtask(fake_redis)
    with pytest.raises(TaskEnqueueError, match="not JSON-serializable"):
        await mtask.task_queue.enqueue(queue_name="q", kwargs={"bad": object()})


# ---------------------------------------------------------------------------
# v0.3.1 hardening regressions (V1, V3, V4)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delivery_attempts_caps_crash_loop(fake_redis):
    """V1: a task that never advances retry_count (e.g. crashes the process,
    here simulated by repeated dequeue+recovery) is sent to DLQ after
    retry_limit + 1 deliveries, and its attempts counter is cleaned up."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q")
    async def handler(**kwargs):
        pass

    worker = make_worker(mtask, retry_limit=3)  # cap = 4 deliveries
    await mtask.task_queue.enqueue(queue_name="q", kwargs={"n": 1})

    # Simulate the poison-pill loop: dequeue (increments the Redis counter),
    # then "crash" before completion by recovering the processing entry back
    # to the main queue without touching retry_count.
    dlq_len = 0
    for _ in range(10):
        task = await mtask.task_queue.dequeue(queue_name="q")
        if task is None:
            break
        attempts = task["_delivery_attempts"]
        if attempts > worker.retry_limit + 1:
            # process_task should now divert it to the DLQ
            await worker.process_task(task, worker_id=1)
            break
        # crash before finishing: move processing entry back to main queue
        await mtask.task_queue.recover_processing_tasks("q")

    dlq_len = await fake_redis.llen("q:dlq")
    assert dlq_len == 1
    dlq_task = json.loads((await fake_redis.lrange("q:dlq", 0, -1))[0])
    assert "max delivery attempts" in dlq_task["error"]
    # Counter cleaned up
    assert await fake_redis.hlen("q:attempts") == 0


@pytest.mark.asyncio
async def test_delivery_attempts_cleared_on_success(fake_redis):
    """V1: a normally-completing task leaves no entry in {queue}:attempts."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q")
    async def handler(**kwargs):
        pass

    worker = make_worker(mtask)
    await mtask.task_queue.enqueue(queue_name="q", kwargs={"n": 1})
    task = await mtask.task_queue.dequeue(queue_name="q")
    assert task["_delivery_attempts"] == 1
    await worker.process_task(task, worker_id=1)
    assert await fake_redis.hlen("q:attempts") == 0


@pytest.mark.asyncio
async def test_timeout_frees_slot_for_uncooperative_handler(fake_redis):
    """V3: a handler that swallows CancelledError must not pin the worker
    slot; process_task returns and the task is retried."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q", timeout=1)
    async def stubborn(**kwargs):
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            # Ignore the cancellation and keep "working" briefly
            await asyncio.sleep(30)

    worker = make_worker(mtask, retry_limit=3)
    worker.cancel_grace_period = 0.2  # keep the test fast
    await mtask.task_queue.enqueue(queue_name="q", kwargs={"n": 1})
    task = await mtask.task_queue.dequeue(queue_name="q")

    # Must return promptly (well under the handler's 30s sleeps)
    await asyncio.wait_for(worker.process_task(task, worker_id=1), timeout=5)

    # Slot freed and task scheduled for retry (parked in delayed zset)
    assert worker._active_tasks == 0
    assert await fake_redis.zcard("q:delayed") == 1
    # The detached coroutine is tracked; cancel it to keep the test clean
    assert worker._detached_tasks
    for t in list(worker._detached_tasks):
        t.cancel()
    await asyncio.gather(*worker._detached_tasks, return_exceptions=True)


@pytest.mark.asyncio
async def test_no_task_loss_when_requeue_fails_after_timeout(fake_redis):
    """V4: if requeue fails after a timeout, the processing entry is kept
    for startup recovery instead of being silently dropped."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q", timeout=1)
    async def slow(**kwargs):
        await asyncio.sleep(30)

    worker = make_worker(mtask, retry_limit=3)
    worker.cancel_grace_period = 0.2
    await mtask.task_queue.enqueue(queue_name="q", kwargs={"n": 1})
    task = await mtask.task_queue.dequeue(queue_name="q")
    assert await fake_redis.llen("q:processing") == 1

    # Make requeue fail
    from mtask import TaskRequeueError

    async def boom(*args, **kwargs):
        raise TaskRequeueError("redis down")

    mtask.task_queue.requeue = boom

    await asyncio.wait_for(worker.process_task(task, worker_id=1), timeout=5)

    # Entry kept in processing (recoverable), not lost
    assert await fake_redis.llen("q:processing") == 1


@pytest.mark.asyncio
async def test_consumer_concurrency_semaphore(fake_redis):
    mtask = make_mtask(fake_redis)
    current = 0
    max_seen = 0
    release = asyncio.Event()

    @mtask.agent(queue_name="q", concurrency=2)
    async def handler(**kwargs):
        nonlocal current, max_seen
        current += 1
        max_seen = max(max_seen, current)
        await release.wait()
        current -= 1

    worker = make_worker(mtask, concurrency=2)
    for i in range(4):
        await mtask.task_queue.enqueue("q", kwargs={"n": i})
    await worker.start()
    await asyncio.sleep(0.5)
    assert max_seen == 2
    release.set()
    await asyncio.sleep(0.3)
    await worker.stop(graceful=True, timeout=5)
    assert worker._active_tasks == 0


@pytest.mark.asyncio
async def test_max_inflight_across_queues(fake_redis):
    mtask = make_mtask(fake_redis)
    mtask.max_inflight = 1
    started = []
    gate = asyncio.Event()

    @mtask.agent(queue_name="a", concurrency=5)
    async def ha(**kwargs):
        started.append("a")
        await gate.wait()

    @mtask.agent(queue_name="b", concurrency=5)
    async def hb(**kwargs):
        started.append("b")
        await gate.wait()

    wa = make_worker(mtask, queue_name="a", concurrency=5)
    wa.inflight_gate = mtask
    wb = make_worker(mtask, queue_name="b", concurrency=5)
    wb.inflight_gate = mtask

    await mtask.task_queue.enqueue("a", kwargs={})
    await mtask.task_queue.enqueue("b", kwargs={})
    await wa.start()
    await wb.start()
    await asyncio.sleep(0.6)
    assert len(started) == 1
    gate.set()
    await wa.stop(graceful=True, timeout=5)
    await wb.stop(graceful=True, timeout=5)


@pytest.mark.asyncio
async def test_heartbeat_written_while_running(fake_redis):
    mtask = make_mtask(fake_redis)
    started = asyncio.Event()

    @mtask.agent(queue_name="q", heartbeat_interval=0.1)
    async def handler(**kwargs):
        started.set()
        await asyncio.sleep(30)

    worker = make_worker(mtask)
    await mtask.task_queue.enqueue("q", kwargs={"n": 1})
    task = await mtask.task_queue.dequeue("q")
    proc = asyncio.create_task(worker.process_task(task, worker_id=1))
    await asyncio.wait_for(started.wait(), timeout=2)
    await asyncio.sleep(0.25)
    beats = await mtask.task_queue.get_heartbeats("q")
    assert task["id"] in beats
    proc.cancel()
    await asyncio.gather(proc, return_exceptions=True)


@pytest.mark.asyncio
async def test_paused_queue_resumes_after_status_key_expires(fake_redis):
    """Sibling workers must not hide a paused queue from the resume monitor."""
    mtask = make_mtask(fake_redis)
    mtask.shutdown_timeout = 2

    @mtask.agent(queue_name="alive")
    async def alive(**kwargs):
        pass

    @mtask.agent(queue_name="paused")
    async def paused(**kwargs):
        pass

    mtask.start_worker("alive")
    mtask.start_worker("paused")
    await asyncio.sleep(0.05)
    assert "alive" in mtask.workers
    assert "paused" in mtask.workers

    await mtask.pause_queue("paused", duration=300)
    assert "paused" not in mtask.workers
    assert "alive" in mtask.workers
    assert mtask.queue_status.get("paused") == "Paused"

    await fake_redis.delete("queue_status:paused")
    await mtask._refresh_queue_statuses()

    assert "paused" in mtask.workers
    assert "alive" in mtask.workers
    assert mtask.queue_status.get("paused") == "Running"

    await mtask.workers["alive"].stop(graceful=True, timeout=2)
    await mtask.workers["paused"].stop(graceful=True, timeout=2)


@pytest.mark.asyncio
async def test_pause_queue_is_idempotent_when_already_paused(fake_redis):
    """Re-pausing a queue whose worker was already stopped must not raise."""
    mtask = make_mtask(fake_redis)
    mtask.shutdown_timeout = 2

    @mtask.agent(queue_name="q")
    async def handler(**kwargs):
        pass

    mtask.start_worker("q")
    await asyncio.sleep(0.05)
    assert "q" in mtask.workers

    await mtask.pause_queue("q", duration=300)
    assert "q" not in mtask.workers
    assert mtask.queue_status.get("q") == "Paused"

    # Worker was popped by _finalize_pause; a second pause must be a no-op.
    await mtask.pause_queue("q", duration=300)
    assert "q" not in mtask.workers
    assert mtask.queue_status.get("q") == "Paused"


@pytest.mark.asyncio
async def test_pause_queue_unknown_queue_still_raises(fake_redis):
    """A queue that was never registered on this instance is still an error."""
    mtask = make_mtask(fake_redis)

    @mtask.agent(queue_name="q")
    async def handler(**kwargs):
        pass

    mtask.start_worker("q")
    await asyncio.sleep(0.05)

    with pytest.raises(mTaskError, match="Queue 'missing' not found."):
        await mtask.pause_queue("missing", duration=30)

    await mtask.workers["q"].stop(graceful=True, timeout=2)


@pytest.mark.asyncio
async def test_run_with_timeout_cancellation_cancels_inner_coro_task(fake_redis):
    """Cancelling the waiter must cancel the inner handler task, not detach it."""
    mtask = make_mtask(fake_redis)
    worker = make_worker(mtask)
    started = asyncio.Event()
    inner_cancelled = asyncio.Event()
    leaked = []

    async def handler():
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            inner_cancelled.set()
            raise
        leaked.append("finished")
        return "done"

    loop = asyncio.get_running_loop()
    never_retrieved = []
    previous_handler = loop.get_exception_handler()

    def capture_exception(loop, context):
        message = context.get("message", "")
        if "never retrieved" in message or "never retrieved" in str(context.get("exception", "")):
            never_retrieved.append(context)
        if previous_handler is not None:
            previous_handler(loop, context)
        else:
            loop.default_exception_handler(context)

    loop.set_exception_handler(capture_exception)
    try:
        waiter = asyncio.create_task(worker._run_with_timeout(handler(), timeout=30))
        await asyncio.wait_for(started.wait(), timeout=2)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        await asyncio.wait_for(inner_cancelled.wait(), timeout=2)
        # Give the loop a turn so a detached inner task would surface.
        await asyncio.sleep(0)
        pending_inner = [
            t for t in asyncio.all_tasks()
            if t is not asyncio.current_task() and not t.done()
        ]
        assert inner_cancelled.is_set()
        assert leaked == []
        assert worker._detached_tasks == set()
        assert pending_inner == []
        assert never_retrieved == []
    finally:
        loop.set_exception_handler(previous_handler)


@pytest.mark.asyncio
async def test_run_with_timeout_cancellation_retrieves_inner_exception(fake_redis):
    """If the inner task raises while the waiter is cancelled, the exception is retrieved."""
    mtask = make_mtask(fake_redis)
    worker = make_worker(mtask)
    started = asyncio.Event()

    async def handler():
        started.set()
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise RuntimeError("handler failed during cancel")

    loop = asyncio.get_running_loop()
    never_retrieved = []
    previous_handler = loop.get_exception_handler()

    def capture_exception(loop, context):
        message = context.get("message", "")
        if "never retrieved" in message:
            never_retrieved.append(context)
        if previous_handler is not None:
            previous_handler(loop, context)
        else:
            loop.default_exception_handler(context)

    loop.set_exception_handler(capture_exception)
    try:
        waiter = asyncio.create_task(worker._run_with_timeout(handler(), timeout=30))
        await asyncio.wait_for(started.wait(), timeout=2)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        # Force GC of any detached task that nobody awaited.
        gc.collect()
        await asyncio.sleep(0)
        assert never_retrieved == []
        assert worker._detached_tasks == set()
    finally:
        loop.set_exception_handler(previous_handler)


@pytest.mark.asyncio
async def test_run_with_timeout_still_propagates_handler_errors(fake_redis):
    """Normal handler failures must still surface through _run_with_timeout."""
    mtask = make_mtask(fake_redis)
    worker = make_worker(mtask)

    async def handler():
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await worker._run_with_timeout(handler(), timeout=5)


@pytest.mark.asyncio
async def test_run_with_timeout_still_times_out(fake_redis):
    """Timeout behaviour is unchanged: TimeoutError after cancelling the handler."""
    mtask = make_mtask(fake_redis)
    worker = make_worker(mtask)
    worker.cancel_grace_period = 0.2

    async def handler():
        await asyncio.sleep(30)

    with pytest.raises(asyncio.TimeoutError):
        await worker._run_with_timeout(handler(), timeout=0.1)
