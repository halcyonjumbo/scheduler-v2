import json
import logging
from datetime import datetime, timedelta
from http import HTTPStatus

from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Variable
from airflow.sdk.exceptions import AirflowException, AirflowFailException
from airflow.timetables.trigger import CronTriggerTimetable

log = logging.getLogger("dxassist_stale_user_notification")

notifyEndpoint = '/v1/internal/stale-users/notify'
runEndpoint = '/v1/internal/stale-users/runs/{run_id}'

# Variables (Admin -> Variables)
# One DAG is built per region, each on its own schedule:
# {"<region>": {"conn_id": "dxassist", "in_country_codes": ["IN"], "not_in_country_codes": [],
#               "schedule": "0 17 * * *", "timezone": "Asia/Kolkata"}}
# A region without "schedule" only runs when triggered manually.
regionsVariable = 'stale_user_regions'
# Basic auth comes from the connection's login/password (HttpHook/HttpSensor apply it)
dryRunVariable = 'stale_user_dry_run'               # "true" / "false"
maxFailedRatioVariable = 'stale_user_max_failed_ratio'  # float, e.g. 0.2

defaultConnId = 'dxassist'
defaultTimezone = 'Asia/Kolkata'
defaultMaxFailedRatio = 0.2
finalStatuses = ('COMPLETED', 'FAILED')

# These errors will not fix themselves on retry.
nonRetryableStatuses = {
    HTTPStatus.BAD_REQUEST,           # country not enabled / empty country list
    HTTPStatus.UNAUTHORIZED,          # wrong salt key
    HTTPStatus.CONFLICT,              # feature off / delivery not configured
    HTTPStatus.UNPROCESSABLE_ENTITY,  # invalid body
    HTTPStatus.SERVICE_UNAVAILABLE,   # Celery not enabled on that deployment
}

defaultArgs = {
    'owner': 'dxassist',
    'depends_on_past': False,
    'start_date': datetime(2026, 10, 29),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def _to_bool(value):
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ('true', '1', 'yes')


def _log_curl(response):
    """Log the request that was actually sent (after connection auth was applied) as a curl."""
    request = response.request
    parts = [f"curl -L -X {request.method} '{request.url}'"]
    parts += [f"-H '{name}: {value}'" for name, value in request.headers.items()]
    if request.body:
        body = request.body.decode() if isinstance(request.body, bytes) else request.body
        parts.append(f"-d '{body}'")
    log.info("Request sent (status %s):\n%s", response.status_code, ' \\\n'.join(parts))


def _run_data(response, action):
    """Return the run's "data" payload or fail/retry the task based on the status code."""
    _log_curl(response)
    if response.status_code == HTTPStatus.OK:
        return response.json()['data']
    message = f'dxassist {action} failed: {response.status_code} {response.text}'
    if response.status_code in nonRetryableStatuses or response.status_code < 500:
        raise AirflowFailException(message)
    raise AirflowException(message)  # other 5xx: let Airflow retry


def trigger_run(conn_id, in_country_codes, not_in_country_codes, **context):
    # dag_run.conf {"dry_run": true} overrides the Variable for a single manual run
    conf = context['dag_run'].conf or {}
    dry_run = _to_bool(conf.get('dry_run', Variable.get(dryRunVariable, default='false')))
    payload = {
        'in_country_codes': in_country_codes,
        'not_in_country_codes': not_in_country_codes,
        'dry_run': dry_run,
    }
    log.info("Triggering stale-user run: %s", payload)

    hook = HttpHook(method='POST', http_conn_id=conn_id)
    response = hook.run(
        endpoint=notifyEndpoint,
        data=json.dumps(payload),
        headers={'Content-Type': 'application/json'},
        extra_options={'check_response': False},
    )
    data = _run_data(response, 'trigger')
    log.info("run_id=%s status=%s", data['run_id'], data['status'])
    return data['run_id']


def run_finished(response):
    if response.status_code != HTTPStatus.OK:
        return False
    status = response.json()['data']['status']
    log.info("dxassist run status: %s", status)
    return status in finalStatuses


def verify_run(conn_id, run_id, **context):
    hook = HttpHook(method='GET', http_conn_id=conn_id)
    response = hook.run(
        endpoint=runEndpoint.format(run_id=run_id),
        extra_options={'check_response': False},
    )
    data = _run_data(response, 'status check')
    counters = data.get('counters') or {}
    log.info(
        "run_id=%s run_date=%s in=%s not_in=%s dry_run=%s status=%s counters=%s",
        run_id, data.get('run_date'), data.get('in_country_codes'),
        data.get('not_in_country_codes'), data.get('dry_run'),
        data['status'], json.dumps(counters, sort_keys=True),
    )

    if data['status'] == 'FAILED':
        raise AirflowFailException(f"dxassist run {run_id} FAILED: {data.get('error')}")
    if data['status'] != 'COMPLETED':
        raise AirflowException(f"dxassist run {run_id} not finished yet: {data['status']}")

    sent = counters.get('sent', 0)
    failed = counters.get('failed', 0)
    maxFailedRatio = float(Variable.get(maxFailedRatioVariable, default=defaultMaxFailedRatio))
    if sent + failed > 0 and failed / (sent + failed) > maxFailedRatio:
        raise AirflowFailException(
            f"dxassist run {run_id}: {failed}/{sent + failed} pushes failed "
            f"(> {maxFailedRatio:.0%} allowed)"
        )


# Read at parse time: one DAG is built per region
regions = Variable.get(regionsVariable, default={}, deserialize_json=True)

for region, regionConfig in regions.items():
    connId = regionConfig.get('conn_id', defaultConnId)
    inCountryCodes = regionConfig.get('in_country_codes', regionConfig.get('country_codes', []))
    notInCountryCodes = regionConfig.get('not_in_country_codes', [])
    cron = regionConfig.get('schedule')
    timezone = regionConfig.get('timezone', defaultTimezone)
    dagId = f'dxassist_stale_user_notification_{region}'

    with DAG(
        dagId,
        default_args=defaultArgs,
        description=f'Mira (O10R) stale-user win-back push notifications via dxassist ({region})',
        schedule=CronTriggerTimetable(cron, timezone=timezone) if cron else None,
        catchup=False,
        max_active_runs=1,
        tags=['dxassist', 'stale-user'],
    ) as dag:
        trigger = PythonOperator(
            task_id='trigger',
            python_callable=trigger_run,
            op_kwargs={
                'conn_id': connId,
                'in_country_codes': inCountryCodes,
                'not_in_country_codes': notInCountryCodes,
            },
            retries=3,
            retry_delay=timedelta(minutes=2),
        )

        wait = HttpSensor(
            task_id='wait',
            http_conn_id=connId,
            endpoint=runEndpoint.format(run_id="{{ ti.xcom_pull(task_ids='trigger') }}"),
            method='GET',
            response_check=run_finished,
            mode='reschedule',
            poke_interval=60,
            timeout=3 * 60 * 60,
            retries=3,
            retry_delay=timedelta(minutes=2),
        )

        verify = PythonOperator(
            task_id='verify',
            python_callable=verify_run,
            op_kwargs={
                'conn_id': connId,
                'run_id': "{{ ti.xcom_pull(task_ids='trigger') }}",
            },
            retries=2,
            retry_delay=timedelta(minutes=2),
        )

        # task dependencies
        trigger >> wait >> verify

    globals()[dagId] = dag
