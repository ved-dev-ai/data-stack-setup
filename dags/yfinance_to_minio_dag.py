from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import yfinance as yf
import pandas as pd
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
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(minutes=10),
}

# Top 5 S&P 500 companies by market cap (as of 2024)
TOP_5_COMPANIES = {
    'AAPL': 'Apple Inc.',
    'MSFT': 'Microsoft Corporation',
    'GOOGL': 'Alphabet Inc.',
    'AMZN': 'Amazon.com Inc.',
    'NVDA': 'NVIDIA Corporation'
}

def extract_stock_data(**context):
    """
    Extract stock data for top 5 S&P 500 companies using yfinance
    """
    logging.info("Starting stock data extraction from Yahoo Finance...")
    
    try:
        all_stock_data = {}
        
        # Get data for last 30 days
        period = "1mo"
        
        for ticker, company_name in TOP_5_COMPANIES.items():
            logging.info(f"Fetching data for {ticker} - {company_name}")
            
            try:
                # Create ticker object
                stock = yf.Ticker(ticker)
                
                # Get historical data
                hist = stock.history(period=period)
                
                # Get company info
                info = stock.info
                
                # Convert DataFrame to dict and handle timestamps
                hist_dict = hist.reset_index().to_dict('records')
                
                # Convert timestamps to strings
                for record in hist_dict:
                    if 'Date' in record:
                        record['Date'] = record['Date'].strftime('%Y-%m-%d')
                
                # Compile data
                stock_data = {
                    'ticker': ticker,
                    'company_name': company_name,
                    'current_price': info.get('currentPrice', 'N/A'),
                    'market_cap': info.get('marketCap', 'N/A'),
                    'pe_ratio': info.get('trailingPE', 'N/A'),
                    'dividend_yield': info.get('dividendYield', 'N/A'),
                    'fifty_two_week_high': info.get('fiftyTwoWeekHigh', 'N/A'),
                    'fifty_two_week_low': info.get('fiftyTwoWeekLow', 'N/A'),
                    'historical_data': hist_dict
                }
                
                all_stock_data[ticker] = stock_data
                logging.info(f"Successfully extracted {len(hist_dict)} days of data for {ticker}")
                
            except Exception as e:
                logging.error(f"Error fetching data for {ticker}: {str(e)}")
                continue
        
        if not all_stock_data:
            raise ValueError("No stock data was successfully extracted")
        
        logging.info(f"Successfully extracted data for {len(all_stock_data)} companies")
        
        # Push data to XCom
        context['ti'].xcom_push(key='stock_data', value=all_stock_data)
        
        return f"Extracted data for {len(all_stock_data)} companies"
    
    except Exception as e:
        logging.error(f"Error in stock data extraction: {str(e)}")
        raise

def upload_to_minio(**context):
    """
    Upload stock data to MinIO
    """
    logging.info("Starting upload to MinIO...")
    
    try:
        # Pull data from XCom
        ti = context['ti']
        data = ti.xcom_pull(key='stock_data', task_ids='extract_stock_data')
        
        if not data:
            raise ValueError("No data received from extraction task")
        
        logging.info(f"Received data for {len(data)} companies from XCom")
        
        # Convert data to JSON string
        json_data = json.dumps(data, indent=2)
        logging.info(f"JSON data size: {len(json_data)} bytes")
        
        # Generate filename with timestamp
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"snp500_top5_stocks_{timestamp}.json"
        
        logging.info(f"Attempting to connect to MinIO with connection ID: minio_conn")
        
        # Use S3Hook to connect to MinIO
        s3_hook = S3Hook(aws_conn_id='minio_conn')
        
        logging.info(f"Connection established. Uploading to bucket 'stock-data' with key '{filename}'")
        
        # Check if bucket exists, create if it doesn't
        bucket_name = 'stock-data'
        try:
            if not s3_hook.check_for_bucket(bucket_name):
                logging.info(f"Bucket '{bucket_name}' does not exist. Creating it...")
                s3_hook.create_bucket(bucket_name)
        except Exception as bucket_error:
            logging.warning(f"Error checking/creating bucket: {bucket_error}")
        
        # Upload to MinIO
        s3_hook.load_string(
            string_data=json_data,
            key=filename,
            bucket_name=bucket_name,
            replace=True
        )
        
        logging.info(f"Successfully uploaded {filename} to MinIO bucket '{bucket_name}'")
        
        # Verify upload
        if s3_hook.check_for_key(key=filename, bucket_name=bucket_name):
            logging.info(f"Verified: File {filename} exists in bucket")
        
        return f"Uploaded {filename} to MinIO"
    
    except Exception as e:
        logging.error(f"Error uploading to MinIO: {str(e)}")
        logging.error(f"Error type: {type(e).__name__}")
        import traceback
        logging.error(f"Traceback: {traceback.format_exc()}")
        raise

def generate_summary(**context):
    """
    Generate a summary report of the stock data
    """
    logging.info("Generating summary report...")
    
    try:
        # Pull data from XCom
        ti = context['ti']
        data = ti.xcom_pull(key='stock_data', task_ids='extract_stock_data')
        
        if not data:
            raise ValueError("No data received from extraction task")
        
        summary = {
            'report_date': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'companies_analyzed': len(data),
            'companies': []
        }
        
        for ticker, stock_info in data.items():
            company_summary = {
                'ticker': ticker,
                'company_name': stock_info['company_name'],
                'current_price': stock_info['current_price'],
                'market_cap': stock_info['market_cap'],
                'pe_ratio': stock_info['pe_ratio'],
                'data_points': len(stock_info['historical_data'])
            }
            summary['companies'].append(company_summary)
            logging.info(f"{ticker}: Price=${stock_info['current_price']}, Market Cap=${stock_info['market_cap']}")
        
        # Convert to JSON
        summary_json = json.dumps(summary, indent=2)
        
        # Generate filename
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f"snp500_summary_{timestamp}.json"
        
        # Upload summary to MinIO
        s3_hook = S3Hook(aws_conn_id='minio_conn')
        bucket_name = 'stock-data'
        
        s3_hook.load_string(
            string_data=summary_json,
            key=filename,
            bucket_name=bucket_name,
            replace=True
        )
        
        logging.info(f"Summary report uploaded: {filename}")
        
        return f"Generated summary for {len(data)} companies"
    
    except Exception as e:
        logging.error(f"Error generating summary: {str(e)}")
        raise

# Define the DAG
with DAG(
    'yfinance_snp500_to_minio',
    default_args=default_args,
    description='Extract top 5 S&P 500 stock data from Yahoo Finance and store in MinIO',
    schedule='0 16 * * 1-5',  # Run at 4 PM (after market close) on weekdays
    catchup=False,
    tags=['yfinance', 'stocks', 'minio', 'etl', 'snp500'],
) as dag:
    
    # Task 1: Extract stock data from Yahoo Finance
    extract_task = PythonOperator(
        task_id='extract_stock_data',
        python_callable=extract_stock_data,
    )
    
    # Task 2: Upload full data to MinIO
    upload_task = PythonOperator(
        task_id='upload_to_minio',
        python_callable=upload_to_minio,
    )
    
    # Task 3: Generate and upload summary
    summary_task = PythonOperator(
        task_id='generate_summary',
        python_callable=generate_summary,
    )
    
    # Set task dependencies
    extract_task >> [upload_task, summary_task]