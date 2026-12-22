"""Run a Spark job as a Kubernetes Job built from its CronJob template.

The CronJobs in deploy/k8s/spark-batch/cronjobs.yaml stay suspended and serve as the
single definition of image, arguments and resources. A Job that runs the template as it
is belongs to its CronJob, so Kubernetes still applies the history limits and updates
`lastSuccessfulTime`, which the health DAG and the Prometheus alerts read. A Job with its
own program arguments has no owner and is removed by `ttlSecondsAfterFinished`.

Airflow may create Jobs but not delete them: `activeDeadlineSeconds` ends a stuck Job.
"""

import time

NAMESPACE = 'airtraffic'
POLL_SECONDS = 5
MAX_API_OUTAGE_SECONDS = 180
LOG_LINES = 300
BATCH_SCRIPT = '/app/src/airtraffic/jobs/batch.py'
CUSTOM_JOB_TTL_SECONDS = 3 * 86400
# Pool một chỗ, tạo khi Airflow khởi động: mỗi lúc chỉ một ứng dụng Spark batch dùng cụm.
SPARK_POOL = 'spark_batch'


def _finished(job):
    """Return 'Complete', 'Failed' or None while the Job is still running."""
    for condition in job.status.conditions or []:
        if condition.status == 'True' and condition.type in ('Complete', 'Failed'):
            return condition.type
    return None


def _owned_by(job, cronjob):
    return any(owner.uid == cronjob.metadata.uid for owner in job.metadata.owner_references or [])


def start_or_adopt(batch, cronjob_name, job_name, run_id, program_args=None, labels=None, deadline_seconds=None):
    """Create the Job, or adopt the same work when it is still running.

    Adopting covers a restart of Airflow in the middle of a run: the retry follows
    the Job already in the cluster instead of starting a second Spark application.
    """
    from kubernetes import client

    cronjob = batch.read_namespaced_cron_job(cronjob_name, NAMESPACE, _request_timeout=30)
    labels = {'airtraffic.io/started-by': 'airflow', **(labels or {})}
    for job in batch.list_namespaced_job(NAMESPACE, _request_timeout=30).items:
        same_work = (_owned_by(job, cronjob) if program_args is None
                     else labels.items() <= (job.metadata.labels or {}).items())
        if same_work and _finished(job) is None:
            print(f'Adopting running Job {job.metadata.name}')
            return job.metadata.name

    template = cronjob.spec.job_template
    owners = None
    if program_args is None:
        owners = [client.V1OwnerReference(api_version='batch/v1', kind='CronJob', name=cronjob_name,
                                          uid=cronjob.metadata.uid, controller=True)]
    else:
        # Giữ cấu hình Spark đứng trước batch.py, chỉ thay tham số của chương trình.
        container = template.spec.template.spec.containers[0]
        container.args = container.args[:container.args.index(BATCH_SCRIPT) + 1] + program_args
        template.spec.ttl_seconds_after_finished = CUSTOM_JOB_TTL_SECONDS
    if deadline_seconds:
        template.spec.active_deadline_seconds = deadline_seconds
    body = client.V1Job(
        api_version='batch/v1', kind='Job',
        metadata=client.V1ObjectMeta(
            name=job_name, namespace=NAMESPACE, owner_references=owners,
            labels={**((template.metadata and template.metadata.labels) or {}), **labels},
            annotations={'airtraffic.io/airflow-run-id': run_id}),
        spec=template.spec)
    batch.create_namespaced_job(NAMESPACE, body, _request_timeout=30)
    print(f'Created Job {job_name} from CronJob {cronjob_name}')
    return job_name


def _print_driver_log(core, job_name):
    from kubernetes.client.exceptions import ApiException

    try:
        pods = core.list_namespaced_pod(NAMESPACE, label_selector=f'batch.kubernetes.io/job-name={job_name}',
                                        _request_timeout=30).items
        for pod in pods:
            print(f'--- {pod.metadata.name} on {pod.spec.node_name} ({pod.status.phase}), last {LOG_LINES} lines')
            print(core.read_namespaced_pod_log(pod.metadata.name, NAMESPACE, tail_lines=LOG_LINES,
                                               _request_timeout=30))
    except ApiException as error:
        # Log chỉ để xem, không quyết định kết quả của Job.
        print(f'Driver log unavailable: {error.status} {error.reason}')


def run_spark_job(cronjob_name, job_name, run_id, **options):
    """Start the Job, wait for it to finish and print the driver log. Raise when it fails."""
    from kubernetes import client, config
    from kubernetes.client.exceptions import ApiException
    from urllib3.exceptions import HTTPError

    config.load_incluster_config()
    batch, core = client.BatchV1Api(), client.CoreV1Api()
    name = start_or_adopt(batch, cronjob_name, job_name, run_id, **options)

    last_seen = time.monotonic()
    while True:
        try:
            job = batch.read_namespaced_job(name, NAMESPACE, _request_timeout=30)
            last_seen = time.monotonic()
        except (ApiException, HTTPError) as error:
            # Kubernetes API gián đoạn ngắn không làm hỏng Job đang chạy; Job bị xóa thì dừng ngay.
            if getattr(error, 'status', None) == 404 or time.monotonic() - last_seen > MAX_API_OUTAGE_SECONDS:
                raise
            print(f'Kubernetes API unavailable, retrying: {type(error).__name__}')
        else:
            result = _finished(job)
            if result:
                break
        time.sleep(POLL_SECONDS)

    _print_driver_log(core, name)
    if result == 'Failed':
        reasons = [f'{c.reason}: {c.message}' for c in job.status.conditions if c.type == 'Failed']
        raise RuntimeError(f'Job {name} failed ({"; ".join(reasons)})')
    seconds = int((job.status.completion_time - job.status.start_time).total_seconds())
    print(f'Job {name} completed in {seconds} s')
    return {'job': name, 'seconds': seconds}
