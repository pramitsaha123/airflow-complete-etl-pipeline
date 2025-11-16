# Requirements:
# pip install apache-airflow pandas requests

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator as DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup
import pandas as pd
import json
import random

# =============================================================================
# DEMO 1: Basic ETL Pipeline with Task Dependencies
# =============================================================================

def extract_data(**context):
    """Extract: Simulate fetching data from API"""
    print("📥 Extracting data from source...")
    
    # Simulate API data
    data = {
        'users': [
            {'id': 1, 'name': 'Alice', 'sales': 35000},
            {'id': 2, 'name': 'Bob', 'sales': 23000},
            {'id': 3, 'name': 'Charlie', 'sales': 18000},
            {'id': 4, 'name': 'Diana', 'sales': 31000},
        ]
    }
    
    # Push data to XCom (Airflow's inter-task communication)
    context['ti'].xcom_push(key='raw_data', value=data)
    print(f"✅ Extracted {len(data['users'])} records")
    return data

def transform_data(**context):
    """Transform: Clean and process data"""
    print("🔄 Transforming data...")
    
    # Pull data from XCom
    data = context['ti'].xcom_pull(key='raw_data', task_ids='extract')
    
    # Transform: Add bonus calculation
    df = pd.DataFrame(data['users'])
    df['bonus'] = df['sales'].apply(lambda x: x * 0.1 if x > 20000 else x * 0.05)
    df['performance'] = df['sales'].apply(
        lambda x: 'Excellent' if x > 25000 else 'Good' if x > 15000 else 'Average'
    )
    
    transformed = df.to_dict('records')
    context['ti'].xcom_push(key='transformed_data', value=transformed)
    print(f"✅ Transformed {len(transformed)} records")
    return transformed

def load_data(**context):
    """Load: Save data to destination"""
    print("💾 Loading data to destination...")
    
    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
    
    # Simulate saving to database/file
    df = pd.DataFrame(data)
    print("\n📊 Final Data Summary:")
    print(df.to_string(index=False))
    print(f"\n💰 Total Bonus: ${df['bonus'].sum():,.2f}")
    print(f"✅ Loaded {len(data)} records successfully")

# =============================================================================
# DEMO 2: Branching and Conditional Logic
# =============================================================================

def check_data_quality(**context):
    """Branch: Decide which path to take based on data quality"""
    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
    
    # Check if high-value sales present
    df = pd.DataFrame(data)
    high_value_count = len(df[df['sales'] > 25000])
    
    print(f"🔍 Quality Check: {high_value_count} high-value sales found")
    
    if high_value_count >= 2:
        return 'send_executive_report'
    else:
        return 'send_standard_report'

def send_executive_report():
    """Send detailed report to executives"""
    print("📧 Sending EXECUTIVE report (high-value sales detected)!")
    print("✉️ Email sent to: executives@company.com")

def send_standard_report():
    """Send standard report"""
    print("📧 Sending standard report")
    print("✉️ Email sent to: team@company.com")

# =============================================================================
# DEMO 3: Task Groups (Parallel Processing)
# =============================================================================

def process_region(region_name, **context):
    """Process data for a specific region"""
    print(f"🌍 Processing data for {region_name}...")
    data = context['ti'].xcom_pull(key='transformed_data', task_ids='transform')
    
    # Simulate region-specific processing
    import time
    time.sleep(1)  # Simulate processing time
    
    print(f"✅ Completed {region_name} processing")
    return f"{region_name}_processed"

# =============================================================================
# DEMO 4: Error Handling and Retries
# =============================================================================

def unreliable_task():
    """Simulate a task that might fail (demonstrates retry logic)"""
    # 30% chance of failure
    if random.random() < 0.3:
        print("❌ Task failed! Will retry...")
        raise Exception("Simulated failure")
    
    print("✅ Task succeeded!")
    return "success"

# =============================================================================
# DEMO 5: Sensor (Wait for External Event)
# =============================================================================

def create_trigger_file():
    """Create a file that the sensor will detect"""
    with open('/tmp/airflow_trigger.txt', 'w') as f:
        f.write('Pipeline triggered!')
    print("✅ Trigger file created")

# =============================================================================
# Main DAG Definition
# =============================================================================

default_args = {
    'owner': 'youtube_demo',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email': ['demo@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,  # Will retry failed tasks 2 times
    'retry_delay': timedelta(seconds=10),
}

# Create the DAG
dag = DAG(
    'airflow_capabilities_demo',
    default_args=default_args,
    description='Comprehensive Airflow demo for YouTube',
    schedule='@daily',  # Changed from schedule_interval
    catchup=False,
    tags=['demo', 'youtube', 'tutorial'],
)

# =============================================================================
# Task Definitions
# =============================================================================

# Start task
start = DummyOperator(
    task_id='start',
    dag=dag,
)

# ETL Tasks
extract = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    dag=dag,
)

transform = PythonOperator(
    task_id='transform',
    python_callable=transform_data,
    dag=dag,
)

load = PythonOperator(
    task_id='load',
    python_callable=load_data,
    dag=dag,
)

# Branching Task
quality_check = BranchPythonOperator(
    task_id='quality_check',
    python_callable=check_data_quality,
    dag=dag,
)

executive_report = PythonOperator(
    task_id='send_executive_report',
    python_callable=send_executive_report,
    dag=dag,
)

standard_report = PythonOperator(
    task_id='send_standard_report',
    python_callable=send_standard_report,
    dag=dag,
)

# Join after branching
join = DummyOperator(
    task_id='join_reports',
    trigger_rule='none_failed_min_one_success',  # Continue if at least one branch succeeds
    dag=dag,
)

# Task Group for Parallel Processing
with TaskGroup('regional_processing', dag=dag) as regional_group:
    north = PythonOperator(
        task_id='process_north',
        python_callable=process_region,
        op_kwargs={'region_name': 'North America'},
        dag=dag,
    )
    
    south = PythonOperator(
        task_id='process_south',
        python_callable=process_region,
        op_kwargs={'region_name': 'South America'},
        dag=dag,
    )
    
    europe = PythonOperator(
        task_id='process_europe',
        python_callable=process_region,
        op_kwargs={'region_name': 'Europe'},
        dag=dag,
    )
    
    asia = PythonOperator(
        task_id='process_asia',
        python_callable=process_region,
        op_kwargs={'region_name': 'Asia'},
        dag=dag,
    )

# Bash Operator
bash_task = BashOperator(
    task_id='bash_command',
    bash_command='echo "✅ Airflow can run bash commands too!" && date',
    dag=dag,
)

# Unreliable task with retries
retry_task = PythonOperator(
    task_id='task_with_retries',
    python_callable=unreliable_task,
    dag=dag,
)

# File Sensor (optional - comment out if you want to skip)
# file_sensor = FileSensor(
#     task_id='wait_for_file',
#     filepath='/tmp/airflow_trigger.txt',
#     fs_conn_id='fs_default',
#     poke_interval=5,
#     timeout=30,
#     dag=dag,
# )

# Final task
finish = DummyOperator(
    task_id='finish',
    dag=dag,
)

# =============================================================================
# Define Task Dependencies (This creates the pipeline flow)
# =============================================================================

# Linear ETL flow
start >> extract >> transform >> load

# Branching flow
load >> quality_check
quality_check >> [executive_report, standard_report]
[executive_report, standard_report] >> join

# Parallel regional processing (FIXED: use regional_group variable)
join >> regional_group

# Additional tasks (FIXED: use regional_group variable)
regional_group >> bash_task >> retry_task >> finish

# =============================================================================
# Visualization Helper
# =============================================================================

def print_dag_structure():
    """Print DAG structure for documentation"""
    print("\n" + "="*60)
    print("AIRFLOW DAG STRUCTURE")
    print("="*60)
    print("""
    start
      ↓
    extract (Pull data from API)
      ↓
    transform (Clean & enrich data)
      ↓
    load (Save to destination)
      ↓
    quality_check (Branch based on data quality)
      ↓
    ├─→ executive_report (High-value sales)
    └─→ standard_report (Normal sales)
      ↓
    join_reports
      ↓
    regional_processing (Parallel tasks)
      ├─→ process_north
      ├─→ process_south
      ├─→ process_europe
      └─→ process_asia
      ↓
    bash_command
      ↓
    task_with_retries (Demonstrates retry logic)
      ↓
    finish
    """)
    print("="*60 + "\n")

if __name__ == "__main__":
    print_dag_structure()