from airflow import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
import io
import json
from confluent_kafka import Producer, Consumer, KafkaError

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026, 3, 19),
    'retries': 1,
}

dag = DAG(
    's3_kafka_pipeline',
    default_args=default_args,
    description='Extract CSV from S3, produce to Kafka, consume and store back to S3',
    schedule='@daily',
    catchup=False,
)

# Kafka configuration
KAFKA_CONFIG = {
    'bootstrap.servers': 'kafka:29092',
    'client.id': 'airflow-producer',
}

CONSUMER_CONFIG = {
    'bootstrap.servers': 'kafka:29092',
    'group.id': 's3-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': True,
}

TOPIC_NAME = 'student-performance-data'

RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")

def fetch_csv_from_s3(**context):
    """
    Task 1: Fetch CSV from S3, store intermediate file in S3 
    """
    ti = context['ti']
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    bucket_name = 'source-etl-file-ak45'
    key = 'sample_dataset.csv'
    
   
    s3_object = s3_hook.get_key(key=key, bucket_name=bucket_name)
    csv_content = s3_object.get()['Body'].read().decode('utf-8')
    
    df = pd.read_csv(io.StringIO(csv_content))
    
    print(f"CSV loaded successfully!")
    print(f"Number of rows: {len(df)}")
    print(f"Number of columns: {len(df.columns)}")
    
    # Store intermediate CSV in S3 (NOT XCom - avoids size limits)
    intermediate_key = f'temp/intermediate_{RUN_ID}.csv'
    s3_hook.load_string(
        string_data=df.to_csv(index=False),
        key=intermediate_key,
        bucket_name=bucket_name,
        replace=True,
    )
    
    print(f"Stored intermediate file at s3://{bucket_name}/{intermediate_key}")
    
    # Push only small metadata to XCom
    ti.xcom_push(key='bucket', value=bucket_name)
    ti.xcom_push(key='intermediate_key', value=intermediate_key)
    ti.xcom_push(key='row_count', value=len(df))
    
    return {'records': len(df), 'bucket': bucket_name}

def produce_to_kafka(**context):
    """
    Task 2: Read from S3 intermediate file, produce to Kafka
    """
    ti = context['ti']
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    # Pull metadata from XCom
    bucket = ti.xcom_pull(key='bucket', task_ids='fetch_csv_from_s3')
    intermediate_key = ti.xcom_pull(key='intermediate_key', task_ids='fetch_csv_from_s3')
    
    print(f"Reading intermediate file from s3://{bucket}/{intermediate_key}")
    
    s3_object = s3_hook.get_key(key=intermediate_key, bucket_name=bucket)
    csv_content = s3_object.get()['Body'].read().decode('utf-8')
    df = pd.read_csv(io.StringIO(csv_content))
    
    print(f"Loaded {len(df)} records from S3")
    
   
    producer = Producer(KAFKA_CONFIG)
    
    # Produce each row to Kafka
    messages_sent = 0
    for idx, row in df.iterrows():
        message = json.dumps(row.to_dict())
        producer.produce(TOPIC_NAME, value=message.encode('utf-8'))
        messages_sent += 1
        
        if messages_sent % 100 == 0:
            producer.flush()
            print(f"Sent {messages_sent} messages to Kafka...")
    
    producer.flush()
    
    print(f"Successfully produced {messages_sent} messages to Kafka topic '{TOPIC_NAME}'")
    
    # Push metadata to XCom
    ti.xcom_push(key='messages_sent', value=messages_sent)
    ti.xcom_push(key='topic', value=TOPIC_NAME)
    ti.xcom_push(key='source_bucket', value=bucket)
    
    return {'messages_sent': messages_sent, 'topic': TOPIC_NAME}

def consume_from_kafka_and_store_to_s3(**context):
    """
    Task 3: Consume from Kafka and store back to S3
    """
    ti = context['ti']
    
    messages_sent = ti.xcom_pull(key='messages_sent', task_ids='produce_to_kafka')
    topic = ti.xcom_pull(key='topic', task_ids='produce_to_kafka')
    source_bucket = ti.xcom_pull(key='source_bucket', task_ids='produce_to_kafka')
    
    print(f"Expecting to consume ~{messages_sent} messages from topic '{topic}'...")
    
    # Initialize Kafka Consumer
    consumer = Consumer(CONSUMER_CONFIG)
    consumer.subscribe([topic])
    
    
    messages = []
    timeout = 15
    start_time = datetime.now()
    
    print(f"Starting to consume messages from topic '{topic}'...")
    
    while True:
        elapsed = (datetime.now() - start_time).total_seconds()
        if elapsed > timeout:
            print(f"Timeout reached after {elapsed} seconds")
            break
        
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            continue
        
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Kafka error: {msg.error()}")
                continue
        
        message_value = msg.value().decode('utf-8')
        messages.append(json.loads(message_value))
        
        if len(messages) % 100 == 0:
            print(f"Consumed {len(messages)} messages...")
    
    consumer.close()
    
    print(f"Total messages consumed: {len(messages)}")
    

    df = pd.DataFrame(messages)
    csv_output = df.to_csv(index=False)
    
 
    s3_hook = S3Hook(aws_conn_id='aws_default')
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    output_key = f'processed/student_performance_processed_{timestamp}.csv'
    
    s3_hook.load_string(
        string_data=csv_output,
        key=output_key,
        bucket_name=source_bucket,
        replace=True,
    )
    
    print(f"Successfully stored processed data to S3: s3://{source_bucket}/{output_key}")
    print(f"Processed DataFrame shape: {df.shape}")
    
    ti.xcom_push(key='output_location', value=f's3://{source_bucket}/{output_key}')
    
    return {
        'messages_consumed': len(messages),
        'output_location': f's3://{source_bucket}/{output_key}'
    }

def store_to_postgres(**context):
    """
    Task 4: Store processed data from S3 into PostgreSQL table
    """
    ti = context['ti']
    
    # Pull S3 location from XCom
    output_location = ti.xcom_pull(key='output_location', task_ids='consume_from_kafka_and_store_to_s3')
    source_bucket = ti.xcom_pull(key='source_bucket', task_ids='produce_to_kafka')
    
    print(f"Reading processed data from S3: {output_location}")
    
    # Read processed CSV from S3
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    # Extract key from S3 URL (s3://bucket/key -> key)
    output_key = output_location.replace(f's3://{source_bucket}/', '')
    
    s3_object = s3_hook.get_key(key=output_key, bucket_name=source_bucket)
    csv_content = s3_object.get()['Body'].read().decode('utf-8')
    df = pd.read_csv(io.StringIO(csv_content))
    
    print(f"Loaded {len(df)} records from S3 for PostgreSQL")
    print(f"Columns: {list(df.columns)}")
    
    pg_hook = PostgresHook(postgres_conn_id='postgres_default')

    # Create table name with timestamp for uniqueness
    table_name = f'student_performance_{RUN_ID}'

    print(f"Creating table '{table_name}' and inserting {len(df)} records...")


    df.columns = [col.lower().replace(' ', '_') for col in df.columns]

    engine = pg_hook.get_sqlalchemy_engine()
    rows_inserted = df.to_sql(
        name=table_name,
        con=engine,
        if_exists='replace',
        index=False,
        method='multi',
        chunksize=1000
    )
    
    print(f"Successfully inserted {rows_inserted} rows into PostgreSQL table '{table_name}'")
    
    result = pg_hook.get_first(f"SELECT COUNT(*) FROM {table_name}")
    print(f"Verification - Total rows in table: {result[0]}")
    
  
    ti.xcom_push(key='postgres_table', value=table_name)
    ti.xcom_push(key='rows_inserted', value=rows_inserted)
    
    return {
        'table_name': table_name,
        'rows_inserted': rows_inserted,
        'postgres_connection': 'postgres_default'
    }


fetch_task = PythonOperator(
    task_id='fetch_csv_from_s3',
    python_callable=fetch_csv_from_s3,
    dag=dag,
)

produce_task = PythonOperator(
    task_id='produce_to_kafka',
    python_callable=produce_to_kafka,
    dag=dag,
)


consume_store_task = PythonOperator(
    task_id='consume_from_kafka_and_store_to_s3',
    python_callable=consume_from_kafka_and_store_to_s3,
    dag=dag,
)


postgres_task = PythonOperator(
    task_id='store_to_postgres',
    python_callable=store_to_postgres,
    dag=dag,
)

fetch_task >> produce_task >> consume_store_task >> postgres_task

# Task 1: Fetch CSV from S3 and push to XCom
# if s3 file is too large, consider using S3 intermediate storage and passing the key via XCom instead of the entire data
# if bychance the does not exist, the task will fail and retry based on the DAG's retry policy and the error will be - 
# ClientError: An error occurred (404) when calling the HeadObject operation: Not Found




#  ti = context['ti']

#     ti is the TaskInstance object - it represents the current running task and provides methods like:

#      - ti.xcom_push(key, value) - store data for other tasks
#      - ti.xcom_pull(key, task_ids) - retrieve data from other tasks
#      - ti.dag_run - access the DAG run object
#      - ti.task - access the task definition

