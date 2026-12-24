import os
from concurrent.futures import ThreadPoolExecutor
from threading import BoundedSemaphore, Lock
from weakref import WeakSet


class BackgroundWriter:
    instances: WeakSet["BackgroundWriter"] = WeakSet()

    def __init__(self, metrics):
        self.metrics = metrics
        self.reset()
        self.instances.add(self)

    def reset(self):
        self.slots = BoundedSemaphore(16)
        self.executor = self._new_executor()

    @staticmethod
    def _new_executor():
        return ThreadPoolExecutor(max_workers=1, thread_name_prefix="vennacor-metrics")

    def submit(self, writes, write=None) -> list:
        metrics, slots, executor = self.metrics, self.slots, self.executor
        if not slots.acquire(blocking=False):
            self._drop(writes, "asgi_overload", "ASGI metrics queue is full; dropping a batch.")
            return []
        claim = Lock()

        def run():
            if not claim.acquire(blocking=False):
                return
            try:
                for error in (write or metrics.writer.write)(writes):
                    metrics._report(error)
            except Exception:
                metrics.logger.exception("ASGI metrics flush failed.")
            finally:
                slots.release()

        try:
            executor.submit(run)
        except RuntimeError as error:
            # A failed thread start leaves the batch queued, so claim it and discard that queue.
            if claim.acquire(blocking=False):
                if self.executor is executor and not executor._shutdown:
                    self.executor = self._new_executor()
                slots.release()
                if "shutdown" in str(error):
                    self._drop(writes, "asgi_shutdown", "ASGI metrics worker is shutting down; dropping a batch.")
                else:
                    self._drop(writes, "asgi_start", "ASGI metrics worker could not start; dropping a batch.")
        return []

    def _drop(self, writes, warning, message):
        self.metrics.guard.count("asgi_overload", sum(row[-1] for row in writes))
        if self.metrics.guard.once(warning, 60):
            self.metrics.logger.warning(message)


def _reset_writers():
    for writer in BackgroundWriter.instances:
        writer.reset()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_writers)
