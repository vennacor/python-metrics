import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

from billiard.exceptions import SoftTimeLimitExceeded, TimeLimitExceeded
from celery import Celery, signals

from vennacor_metrics import celery, process

from .conftest import REDIS, metrics
from .test_celery import settled, task

app = Celery("limits", broker=f"{REDIS}/14", backend=f"{REDIS}/13")


@app.task(name="tests.sleep")
def sleep_task(seconds):
    time.sleep(seconds)
    return metrics.process_id()


@contextmanager
def prefork_worker(module):
    command = [sys.executable, "-m", "celery", "-A", f"{module}:app", "worker",
               "-P", "prefork", "-c", "1", "-Q", "limits", "--loglevel=WARNING"]
    worker = subprocess.Popen(command, cwd=Path(__file__).parents[1])
    try:
        yield
    finally:
        worker.terminate()
        worker.wait(timeout=20)


def test_warm_shutdown_removes_the_worker_heartbeat(scrape):
    with prefork_worker("tests.heartbeat_worker"):
        pid = sleep_task.apply_async((0,), queue="limits").get(timeout=25)
        series = f'app_{process.HEARTBEAT}{{process="{pid}",role="celery_worker"}}'
        assert series in settled(scrape, series)
    assert f"app_{process.HEARTBEAT}{{" not in scrape()


def test_prefork_time_limits(scrape, monkeypatch):
    with prefork_worker("tests.test_celery_outcomes"):
        def run(seconds, **limits):
            return sleep_task.apply_async((seconds,), queue="limits", **limits).get(timeout=25, propagate=False)

        def count(status, output):
            label = f'app_queue_job_duration_seconds_count{{queue="limits",job_class="tests.sleep",status="{status}"}} '
            return next((int(line[len(label):]) for line in output.splitlines() if line.startswith(label)), 0)

        pid = run(0)
        gauge = f'app_queue_jobs_in_progress{{process="{pid}",queue="limits"}}'
        assert (count("time_limit", scrape()), count("failed", scrape())) == (0, 0)
        assert isinstance(run(30, soft_time_limit=2, time_limit=12), SoftTimeLimitExceeded)
        output = settled(scrape, 'job_class="tests.sleep",status="time_limit"} 1')
        assert (count("time_limit", output), count("failed", output)) == (1, 0)
        assert isinstance(run(30, time_limit=3), TimeLimitExceeded)
        replacement = run(0)
        assert replacement != pid
        idle = f'app_queue_jobs_in_progress{{process="{replacement}",queue="limits"}} 0'
        output = settled(scrape, idle)
        assert idle in output and f"{gauge} 1" in output
        assert (count("time_limit", output), count("failed", output)) == (2, 0)
        future = time.time() + 31
        monkeypatch.setattr(time, "time", lambda: future)
        assert gauge not in scrape()


def test_running_and_rejected(scrape):
    tasks = [task(0), task(0), task(1)]
    for t in tasks:
        signals.task_prerun.send(sleep_task, task=t, task_id=t.request.id)
    series = f'app_queue_jobs_in_progress{{process="{metrics.process_id()}",queue="batch"}}'
    assert f"{series} 3" in settled(scrape, f"{series} 3")
    first, *remaining = tasks
    signals.task_postrun.send(sleep_task, task=first, task_id=first.request.id, state="RETRY")
    assert f"{series} 2" in settled(scrape, f"{series} 2")
    for t in remaining:
        signals.task_postrun.send(sleep_task, task=t, task_id=t.request.id, state="SUCCESS")
    assert f"{series} 0" in settled(scrape, f"{series} 0")
    for signal in (signals.task_unknown, signals.task_rejected):
        signal.send(None, message=t.request, name="unregistered-name")
    output = scrape()
    assert 'job_class="tests.job",status="released"} 1' in output
    assert 'job_class="tests.job",status="processed"} 2' in output
    for reason in ("unknown", "rejected"):
        assert f'app_queue_jobs_rejected_total{{queue="batch",reason="{reason}"}} 1' in output
    assert "unregistered-name" not in output


def test_revokes_release_entries_and_bound_tracking(scrape, monkeypatch, caplog):
    for i in range(1000):
        t = task(i)
        celery._prerun(task_id=t.request.id, task=t)
        celery._revoked(request=t.request)
    assert not celery._running
    assert 'job_class="tests.job",status="revoked"} 1000' in scrape()
    monkeypatch.setattr(celery, "_limit", 3)
    for i in range(10):
        t = task(i)
        celery._prerun(task_id=t.request.id, task=t)
    assert [task_id for task_id, _ in celery._running] == ["7", "8", "9"]
    assert caplog.text.count("dropping oldest task") == 1
    for i in range(7, 10):
        celery._revoked(request=task(i).request)
