
from airflow import DAG
from datetime import datetime, timedelta
from airflow_plugins.dag_task_definitions.common_task import CommonTask
from airflow_plugins.dag_task_definitions.lineage_task import LineageTask
import airflow_plugins.dag_task_definitions.feed_control_callbacks as feed_control_callbacks

common_task = CommonTask(dag_id='local2_331_270', dag_params={})
lineage_task = LineageTask(dag_id='local2_331_270', dag_params={})

default_args = {
    'owner': 'bh',
    'start_date': datetime.now() - timedelta(days=1),
    'retries': 0
}

with DAG(
    dag_id='local2_331_270',
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=['dev'],
    params={
    "customer_root_base": "/Workspace/Shared/codespace",
    "pipelines_base_path": "/Workspace/Shared/codespace/pipelines",
    "runtime_params_base_path": "/Workspace/Shared/runtime_params",
    "bh_environment_name": "local-dev",
    "bh_environment_id": 15,
    "bh_kc_secret_url": "bh-app-local-local-keycloak-15-v1-secrets",
    "cloud_type": "local",
    "cloud_provider": "databricks",
    "engine_version": "3.2.6",
    "driver_jars": "postgresql-42.7.12.jar"
}
) as dag:


    from airflow.operators.python import PythonOperator
    start_flow_task = PythonOperator(
        task_id='start_flow_task',
        python_callable=common_task.start_dag_task,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
        params = {
            'flow_id': 270,
            'flow_name': 'local2_331',
            'flow_key': 'local2_331',
            'bh_project_id': 2,
            'project_name': 'local',
            'flow_tags': [{'key': 'environment', 'value': 'dev'}],
            'flow_type': 'DATA_PIPELINE',
            'tenant_id': 1,
            'flow_status': 'In Progress',
        }
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.feed_control.db_ingest.prepare_task import (
        prepare_db_ingest,
    )

    _prepare_params = {
        "feed_name": "local2",
        "input_key": "ops_sim.table1",
        "watermark_enabled": False,
        "watermark_name": "incremental",
        "watermark_type": "TIMESTAMP",
        "timestamp_column": "<<timestamp_column>>",
        "incremental_operator": ">",
        "lookback_interval": "",
        "watermark_ts_column": "load_ts",
        "feed_key_column": "feed_name",
        "watermark_None_sentinel": "1901-01-01 00:00:00",
        "control_catalog": "cinqdev",
        "control_schema": "control",
        "feed_id": "local2"
    }
    prepare_db_ingest = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='prepare_db_ingest',
        python_callable=prepare_db_ingest,
        params=_prepare_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.empty import EmptyOperator

    create_compute = EmptyOperator(
        task_id='create_compute',
        # Local TTU: no cluster create in the DAG
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    from airflow.operators.python import PythonOperator
    from airflow_plugins.compute_pool.local_ttu import submit_job_to_local_ttu

    _local_ttu_params = {
        "compute_id": "local-ttu",
        "job_config": {
            "pipeline_id": 198
        }
    }
    run_pipelines_table1_331 = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='run_pipelines_table1_331',
        python_callable=submit_job_to_local_ttu,
        params=_local_ttu_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.python import PythonOperator
    from airflow_plugins.feed_control.db_ingest.finalize_task import (
        finalize_db_ingest,
    )

    _finalize_params = {
        "feed_name": "local2",
        "input_key": "ops_sim.table1",
        "watermark_enabled": False,
        "watermark_name": "incremental",
        "watermark_type": "TIMESTAMP",
        "watermark_ts_column": "load_ts",
        "feed_key_column": "feed_name",
        "control_catalog": "cinqdev",
        "control_schema": "control",
        "batch_id": "{{ task_instance.xcom_pull(task_ids='prepare_db_ingest', key='batch_id') }}",
        "new_watermark_ts": "<<new_watermark_ts>>"
    }
    finalize_db_ingest = PythonOperator(
        pre_execute=common_task.pre_execute_callback,
        task_id='finalize_db_ingest',
        python_callable=finalize_db_ingest,
        params=_finalize_params,
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.empty import EmptyOperator

    delete_compute = EmptyOperator(
        task_id='delete_compute',
        # Local TTU: no cluster teardown in the DAG
        on_success_callback=common_task.success_callback,
        on_failure_callback=common_task.failure_callback,
    )


    from airflow.operators.python import PythonOperator
    end_flow_task = PythonOperator(
        task_id='end_flow_task',
        pre_execute=common_task.pre_execute_callback,
        python_callable=common_task.end_dag_task,
        on_success_callback=common_task.flow_success_callback,
        on_failure_callback=common_task.failure_callback,
    )

    start_flow_task >> prepare_db_ingest
    prepare_db_ingest >> create_compute
    create_compute >> run_pipelines_table1_331
    run_pipelines_table1_331 >> finalize_db_ingest
    finalize_db_ingest >> delete_compute
    create_compute >> delete_compute
    delete_compute >> end_flow_task
