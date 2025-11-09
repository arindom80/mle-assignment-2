"""
DAG 1: Data Processing Pipeline
Processes Bronze → Silver → Gold layers
Runs monthly from 2023-01-01 to 2024-12-01
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
import sys

# Add project root to path
sys.path.insert(0, '/opt/airflow')

# Import configuration directly
import importlib.util
spec = importlib.util.spec_from_file_location("pipeline_config", "/opt/airflow/pipeline_config/config.py")
pipeline_config = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pipeline_config)

AIRFLOW_RETRIES = pipeline_config.AIRFLOW_RETRIES
AIRFLOW_RETRY_DELAY_MINUTES = pipeline_config.AIRFLOW_RETRY_DELAY_MINUTES

# Default arguments
default_args = {
    'owner': 'ml-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': AIRFLOW_RETRIES,
    'retry_delay': timedelta(minutes=AIRFLOW_RETRY_DELAY_MINUTES),
}

# DAG definition
dag = DAG(
    'data_processing_dag_1',
    default_args=default_args,
    description='Data processing pipeline: Bronze → Silver → Gold',
    schedule_interval='0 0 1 * *',  # Monthly on the 1st
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2024, 12, 1),
    catchup=True,
    max_active_runs=1,
    tags=['data-processing', 'bronze', 'silver', 'gold'],
)

# ============================================================================
# DATA PROCESSING TASKS
# ============================================================================

begin_pipeline = DummyOperator(
    task_id='begin_data_processing',
    dag=dag,
)

# Bronze Layer
begin_bronze_layer = DummyOperator(
    task_id='begin_bronze_layer',
    dag=dag,
)

process_bronze_tables = BashOperator(
    task_id='process_bronze_tables',
    bash_command="""
    cd /opt/airflow && \
    python src/run_bronze_processing.py --snapshot_date {{ ds }}
    """,
    dag=dag,
)

finish_bronze_layer = DummyOperator(
    task_id='finish_bronze_layer',
    dag=dag,
)

# Silver Layer
begin_silver_layer = DummyOperator(
    task_id='begin_silver_layer',
    dag=dag,
)

process_silver_tables = BashOperator(
    task_id='process_silver_tables',
    bash_command="""
    cd /opt/airflow && \
    python src/run_silver_processing.py --snapshot_date {{ ds }}
    """,
    dag=dag,
)

finish_silver_layer = DummyOperator(
    task_id='finish_silver_layer',
    dag=dag,
)

# Gold Layer
begin_gold_layer = DummyOperator(
    task_id='begin_gold_layer',
    dag=dag,
)

process_gold_tables = BashOperator(
    task_id='process_gold_tables',
    bash_command="""
    cd /opt/airflow && \
    python src/run_gold_processing.py --snapshot_date {{ ds }}
    """,
    dag=dag,
)

finish_gold_layer = DummyOperator(
    task_id='finish_gold_layer',
    dag=dag,
)

# Pipeline complete
finish_data_processing = DummyOperator(
    task_id='finish_data_processing',
    dag=dag,
)

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================

begin_pipeline >> begin_bronze_layer
begin_bronze_layer >> process_bronze_tables >> finish_bronze_layer

finish_bronze_layer >> begin_silver_layer
begin_silver_layer >> process_silver_tables >> finish_silver_layer

finish_silver_layer >> begin_gold_layer
begin_gold_layer >> process_gold_tables >> finish_gold_layer

finish_gold_layer >> finish_data_processing
