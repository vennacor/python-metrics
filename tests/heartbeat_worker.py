from vennacor_metrics.process import instrument_process

from .conftest import metrics
from .test_celery_outcomes import app

instrument_process(metrics, heartbeat=True)
