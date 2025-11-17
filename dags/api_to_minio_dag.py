from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import requests
import json
import logging

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_data_from_api(**context):
    """
    Extract data from a public API (JSONPlaceholder - fake REST API)
    """
    logging.info("Starting data extraction from API...")
    
    # Using JSONPlaceholder API as example
    api_url = "https://jsonplaceholder.typicode.com/posts"
    
    try:
        response = requests.get(api_url)
        response.raise_for_status()
        data = response.json()
        
        logging.info(f"Successfully extracted {len(data)} records from API")
        
        # Push data to XCom for next task
        context['ti'].xcom_push(key='api_data', value=data)
        
        return f"Extracted {len(data)} records"
    
    except Exception as e:
        logging.error(f"Error extracting data from API: {str(e)}")
        raise

def upload_to_minio(**context):
    """
    Upload extracted data to MinIO
    """
    logging.info("Starting upload to MinIO...")
    
    # Pull data from XCom
    ti = context['ti']
    data = ti.xcom_pull(key='api_data', task_ids='extract_api_data')
    
    if not data:
        raise ValueError("No data received from extraction task")
    
    # Convert data to JSON string
    json_data = json.dumps(data, indent=2)
    
    # Generate filename with timestamp
    execution_date = datetime.now().strftime('%Y%m%d_%H%M%S')
    filename = f"api_data_{execution_date}.json"
    
    try:
        # Use S3Hook to connect to MinIO (MinIO is S3-compatible)
        s3_hook = S3Hook(aws_conn_id='minio_conn')
        
        # Upload to MinIO
        s3_hook.load_string(
            string_data=json_data,
            key=filename,
            bucket_name='airflow-data',
            replace=True
        )
        
        logging.info(f"Successfully uploaded {filename} to MinIO bucket 'airflow-data'")
        
        return f"Uploaded {filename} to MinIO"
    
    except Exception as e:
        logging.error(f"Error uploading to MinIO: {str(e)}")
        raise

def test_minio_connection(**context):
    """Test MinIO connection"""
    logging.info("Testing MinIO connection...")
    
    try:
        s3_hook = S3Hook(aws_conn_id='minio_conn')
        
        # Try to list buckets
        conn = s3_hook.get_conn()
        buckets = conn.list_buckets()
        
        logging.info(f"Successfully connected to MinIO!")
        logging.info(f"Available buckets: {[b['Name'] for b in buckets['Buckets']]}")
        
        return "Connection successful"
    except Exception as e:
        logging.error(f"Connection failed: {str(e)}")
        raise

# Define the DAG
with DAG(
    'api_to_minio_pipeline',
    default_args=default_args,
    description='Extract data from public API and store in MinIO',
    schedule='@daily',  # Run daily
    catchup=False,
    tags=['api', 'minio', 'etl'],
) as dag:
    
    # Add this as a task to test
    test_task = PythonOperator(
    task_id='test_minio_connection',
    python_callable=test_minio_connection,
)
    
    # Task 1: Extract data from API
    extract_task = PythonOperator(
        task_id='extract_api_data',
        python_callable=extract_data_from_api,
    )
    
    # Task 2: Upload to MinIO
    upload_task = PythonOperator(
        task_id='upload_to_minio',
        python_callable=upload_to_minio,
    )
    
    # Set task dependencies
    extract_task >> upload_task