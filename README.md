# S3 → Kafka → S3 Data Pipeline with Airflow

## 📋 Overview

This project implements an ETL (Extract, Transform, Load) pipeline using **Apache Airflow** that:

1. **Extracts** CSV data from an S3 bucket
2. **Transforms** by sending data through Kafka
3. **Loads** processed data back to S3

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         AIRFLOW DAG PIPELINE                            │
│                                                                         │
│   ┌──────────────┐      ┌──────────────┐      ┌──────────────────┐    │
│   │   TASK 1     │      │   TASK 2     │      │     TASK 3       │    │
│   │   FETCH      │─────►│   PRODUCE    │─────►│   CONSUME &      │    │
│   │              │      │              │      │   STORE          │    │
│   │ • Read CSV   │      │ • Read temp  │      │ • Read Kafka     │    │
│   │ • Store temp │      │ • Send Kafka │      │ • Write to S3    │    │
│   │ • XCom keys  │      │ • XCom meta  │      │                  │    │
│   └──────────────┘      └──────────────┘      └──────────────────┘    │
│         │                       │                       │              │
│         ▼                       ▼                       ▼              │
│      S3 Bucket              Kafka Topic            S3 Bucket           │
│      (source)              (message queue)        (processed)          │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 🏗️ Architecture

### Services Used

| Service | Purpose | Port |
|---------|---------|------|
| **Airflow** | Workflow orchestration | 8080 |
| **PostgreSQL** | Airflow metadata database | 5432 |
| **Kafka** | Message broker | 9092 |
| **Zookeeper** | Kafka coordination | 2181 |
| **Kafka UI** | Kafka monitoring | 8090 |

### Data Flow

```
S3 (CSV File)
    │
    ▼
┌─────────────────────────────────┐
│  Task 1: fetch_csv_from_s3      │
│  • Downloads CSV from S3        │
│  • Converts to pandas DataFrame │
│  • Saves intermediate CSV to S3 │
│  • Pushes file path to XCom     │
└─────────────────────────────────┘
    │
    │ XCom: {bucket, intermediate_key, row_count}
    ▼
┌─────────────────────────────────┐
│  Task 2: produce_to_kafka       │
│  • Reads intermediate CSV from  │
│    S3 (using XCom keys)         │
│  • Converts each row to JSON    │
│  • Sends to Kafka topic         │
│  • Pushes metadata to XCom      │
└─────────────────────────────────┘
    │
    │ XCom: {messages_sent, topic, source_bucket}
    ▼
┌─────────────────────────────────┐
│  Task 3: consume_and_store      │
│  • Consumes messages from Kafka │
│  • Converts to DataFrame        │
│  • Saves processed CSV to S3    │
│  • Pushes output location       │
└─────────────────────────────────┘
    │
    ▼
S3 (Processed CSV)
```

---

## 📂 Project Structure

```
airflow/
├── docker-compose.yml      # All services (Airflow, Kafka, etc.)
├── .env                    # Environment variables
├── dags/
│   └── api.py             # Main DAG pipeline code
├── config/
│   └── airflow.cfg        # Airflow configuration
├── logs/                   # Task execution logs
└── plugins/                # Custom Airflow plugins
```

---

## 🔑 Key Concepts Explained

### What is XCom?

**XCom (Cross-Communication)** is Airflow's mechanism for tasks to exchange small amounts of data.

```python
# Push data to XCom (Task 1)
ti.xcom_push(key='bucket', value='my-bucket')

# Pull data from XCom (Task 2)
bucket = ti.xcom_pull(key='bucket', task_ids='fetch_csv_from_s3')
```

### Understanding `**context` and `ti`

In your DAG functions, you'll see `**context` and `ti = context['ti']`. Here's how they work:

#### The `**context` Pattern

Airflow automatically passes execution metadata to your Python functions via a dictionary called **context**. The `**` operator unpacks this dictionary into keyword arguments:

```python
# Airflow internally calls your function like this:
context = {
    'ti': <TaskInstance object>,           # Current task execution
    'ds': '2026-03-19',                    # Execution date (YYYY-MM-DD)
    'dag': <DAG object>,                   # Your DAG
    'execution_date': datetime(2026,3,19), # Logical date
    'dag_run': <DagRun object>,            # DAG run info
    'task': <Task object>,                 # Task definition
    'templates_dict': {...},               # Rendered templates
    # ... 20+ more keys
}

# Then calls:
produce_to_kafka(**context)

# Which is equivalent to:
produce_to_kafka(
    ti=<TaskInstance>,
    ds='2026-03-19',
    dag=<DAG>,
    execution_date=datetime(...),
    # ...
)
```

#### The `ti` (TaskInstance) Object

`ti = context['ti']` gets the **TaskInstance** object, which represents the current running task. It provides methods for:

| Method | Purpose |
|--------|---------|
| `ti.xcom_push(key, value)` | Store data for other tasks |
| `ti.xcom_pull(key, task_ids)` | Retrieve data from other tasks |
| `ti.dag_run` | Access the DAG run object |
| `ti.task` | Access the task definition |

#### Data Flow with context and XCom

```
┌─────────────────────┐
│  fetch_csv_from_s3  │
│  **context          │
│  ─────────────────  │
│  ti = context['ti'] │
│                     │
│  ti.xcom_push:      │
│    - bucket         │
│    - intermediate_key│
│    - row_count      │
└──────────┬──────────┘
           │ XCom
           ▼
┌─────────────────────┐
│  produce_to_kafka   │
│  **context          │
│  ─────────────────  │
│  ti = context['ti'] │
│                     │
│  ti.xcom_pull:      │
│    - bucket         │
│    - intermediate_key│
│                     │
│  ti.xcom_push:      │
│    - messages_sent  │
│    - topic          │
│    - source_bucket  │
└──────────┬──────────┘
           │ XCom
           ▼
┌─────────────────────────────┐
│  consume_from_kafka_...     │
│  **context                  │
│  ─────────────────────────  │
│  ti = context['ti']         │
│                             │
│  ti.xcom_pull:              │
│    - messages_sent          │
│    - topic                  │
│    - source_bucket          │
│                             │
│  ti.xcom_push:              │
│    - output_location        │
└─────────────────────────────┘
```

#### Why Use `**context`?

```python
# Option 1: Access via dictionary
def my_task(**context):
    ti = context['ti']
    ds = context['ds']

# Option 2: Direct parameter access (also works)
def my_task(ti=None, ds=None, **kwargs):
    # Access ti and ds directly
    bucket = ti.xcom_pull(...)
```

Both work! The `**context` pattern is Airflow convention and gives you flexibility to access only what you need.

### ⚠️ XCom Size Limitations

| Storage Backend | XCom Limit |
|-----------------|------------|
| PostgreSQL (default) | ~48 KB |
| MySQL | ~64 KB |
| Redis | ~1 MB |

**Problem:** If you try to push large data (like 100 rows × 8 columns = ~5 KB), it might fail!

**Solution:** Store large data in **S3** and only pass the **file path** via XCom.

### ❌ Wrong Approach (XCom for Large Data)

```python
def fetch_csv_from_s3(**context):
    df = pd.read_csv('data.csv')
    data = df.to_dict(orient='records')  # 100 records = ~50 KB
    
    # ❌ This might fail due to XCom size limit!
    context['ti'].xcom_push(key='csv_data', value=data)
```

### ✅ Correct Approach (S3 for Large Data)

```python
def fetch_csv_from_s3(**context):
    df = pd.read_csv('data.csv')
    
    # ✅ Store data in S3
    s3_hook.load_string(
        string_data=df.to_csv(index=False),
        key='temp/intermediate.csv',
        bucket_name='my-bucket'
    )
    
    # ✅ Only push small metadata to XCom
    context['ti'].xcom_push(key='intermediate_key', value='temp/intermediate.csv')
```

---

## 🚀 How to Run

### 1. Start All Services

```bash
docker-compose up -d
```

Wait 2-3 minutes for all services to start.

### 2. Access Airflow UI

- **URL:** http://localhost:8080
- **Username:** `airflow`
- **Password:** `airflow`

### 3. Configure AWS Connection

1. Go to **Admin** → **Connections**
2. Click **+** (Add New)
3. Fill in:
   - **Conn Id:** `aws_default`
   - **Conn Type:** `Amazon Web Services`
   - **AWS Access Key ID:** Your AWS key
   - **AWS Secret Access Key:** Your AWS secret
   - **Extra (JSON):** `{"region_name": "us-east-1"}` (your region)
4. Click **Save**

### 4. Upload CSV to S3

Upload your CSV file to the S3 bucket:

```bash
aws s3 cp your-file.csv s3://source-etl-file-ak45/sample_dataset.csv
```

### 5. Trigger the DAG

**Option A: Via UI**
1. Go to **DAGs** page
2. Find `s3_kafka_pipeline`
3. Toggle ON
4. Click **Play button** (▶)

**Option B: Via CLI**
```bash
docker exec airflow-airflow-apiserver-1 airflow dags trigger s3_kafka_pipeline
```

### 6. Monitor Execution

1. Click on DAG name to see **Graph View**
2. Click individual tasks to see **logs**
3. Check **Kafka UI**: http://localhost:8090

---

## 📝 Code Breakdown

### Task 1: Fetch CSV from S3

```python
def fetch_csv_from_s3(**context):
    # Get S3Hook for AWS operations
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    # Download CSV from S3
    s3_object = s3_hook.get_key(key='sample_dataset.csv', bucket_name='source-etl-file-ak45')
    csv_content = s3_object.get()['Body'].read().decode('utf-8')
    
    # Convert to DataFrame
    df = pd.read_csv(io.StringIO(csv_content))
    
    # Store intermediate file in S3 (NOT XCom!)
    s3_hook.load_string(
        string_data=df.to_csv(index=False),
        key='temp/intermediate_20260319_145456.csv',
        bucket_name='source-etl-file-ak45'
    )
    
    # Push only small metadata to XCom
    ti = context['ti']
    ti.xcom_push(key='bucket', value='source-etl-file-ak45')
    ti.xcom_push(key='intermediate_key', value='temp/intermediate_20260319_145456.csv')
    ti.xcom_push(key='row_count', value=len(df))
```

**What it does:**
- Downloads CSV from S3
- Converts to pandas DataFrame
- Saves back to S3 as intermediate file
- Stores file path in XCom (not the data!)

---

### Task 2: Produce to Kafka

```python
def produce_to_kafka(**context):
    ti = context['ti']
    s3_hook = S3Hook(aws_conn_id='aws_default')
    
    # Get file path from XCom
    intermediate_key = ti.xcom_pull(key='intermediate_key', task_ids='fetch_csv_from_s3')
    bucket = ti.xcom_pull(key='bucket', task_ids='fetch_csv_from_s3')
    
    # Read intermediate CSV from S3
    s3_object = s3_hook.get_key(key=intermediate_key, bucket_name=bucket)
    csv_content = s3_object.get()['Body'].read().decode('utf-8')
    df = pd.read_csv(io.StringIO(csv_content))
    
    # Initialize Kafka Producer
    producer = Producer({'bootstrap.servers': 'kafka:29092'})
    
    # Send each row to Kafka
    for idx, row in df.iterrows():
        message = json.dumps(row.to_dict())
        producer.produce('student-performance-data', value=message.encode('utf-8'))
    
    producer.flush()
    
    # Push metadata to XCom
    ti.xcom_push(key='messages_sent', value=len(df))
    ti.xcom_push(key='topic', value='student-performance-data')
```

**What it does:**
- Reads intermediate file from S3 (using XCom path)
- Converts each row to JSON
- Sends to Kafka topic
- Stores message count in XCom

---

### Task 3: Consume from Kafka & Store to S3

```python
def consume_from_kafka_and_store_to_s3(**context):
    ti = context['ti']
    
    # Get topic from XCom
    topic = ti.xcom_pull(key='topic', task_ids='produce_to_kafka')
    
    # Initialize Kafka Consumer
    consumer = Consumer({
        'bootstrap.servers': 'kafka:29092',
        'group.id': 's3-consumer-group'
    })
    consumer.subscribe([topic])
    
    # Consume messages
    messages = []
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        
        message_value = msg.value().decode('utf-8')
        messages.append(json.loads(message_value))
    
    consumer.close()
    
    # Convert to DataFrame and save to S3
    df = pd.DataFrame(messages)
    csv_output = df.to_csv(index=False)
    
    s3_hook = S3Hook(aws_conn_id='aws_default')
    s3_hook.load_string(
        string_data=csv_output,
        key='processed/output_20260319_145456.csv',
        bucket_name='source-etl-file-ak45'
    )
```

**What it does:**
- Reads messages from Kafka
- Converts to DataFrame
- Saves processed CSV to S3

---

## 🔍 Understanding Task Dependencies

```python
# Define task order
fetch_task >> produce_task >> consume_store_task
```

This means:
- `produce_task` waits for `fetch_task` to complete
- `consume_store_task` waits for `produce_task` to complete
- If any task fails, downstream tasks don't run

**Visual representation:**
```
fetch_task ──► produce_task ──► consume_store_task
   (1)            (2)                 (3)
```

---

## 🛠️ Troubleshooting

### Error: 404 Not Found

**Cause:** CSV file doesn't exist in S3

**Fix:**
```bash
# Check what files exist in your bucket
aws s3 ls s3://source-etl-file-ak45/

# Upload the file
aws s3 cp your-file.csv s3://source-etl-file-ak45/sample_dataset.csv
```

### Error: XCom size limit exceeded

**Cause:** Trying to push large data to XCom

**Fix:** Use S3 intermediate storage (already implemented in this code)

### Error: Kafka connection failed

**Cause:** Kafka not running or wrong hostname

**Fix:**
```bash
# Check Kafka is running
docker-compose ps kafka

# Restart if needed
docker-compose restart kafka
```

### Task stuck in queued state

**Cause:** Airflow worker not running

**Fix:**
```bash
docker-compose logs airflow-worker
```

---

## 📊 Monitoring

### View Task Logs

```bash
# Via UI: Click task → Log tab

# Via CLI
docker-compose logs airflow-dag-processor --tail=50
```

### Check Kafka Messages

1. Open **Kafka UI**: http://localhost:8090
2. Click on cluster
3. Select topic `student-performance-data`
4. View messages

### Check S3 Output

```bash
# List processed files
aws s3 ls s3://source-etl-file-ak45/processed/

# Download output
aws s3 cp s3://source-etl-file-ak45/processed/output_20260319_145456.csv ./output.csv
```

---

## 🎯 Key Takeaways

1. **XCom is for small data only** (metadata, file paths, counts)
2. **Use S3 for large data** (CSV files, DataFrames, JSON arrays)
3. **Task dependencies** ensure correct execution order
4. **Airflow handles retries** automatically on failure
5. **All task communication** happens via XCom + S3

---

## 📚 Additional Resources

- [Airflow Documentation](https://airflow.apache.org/docs/)
- [XCom Guide](https://airflow.apache.org/docs/apache-airflow/stable/concepts/xcoms.html)
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Airflow Docker Stack](https://airflow.apache.org/docs/docker-stack/index.html)

---

## 🙋 Common Questions

**Q: Why not send all data via XCom?**  
A: XCom has size limits (~48 KB). Large data will cause failures.

**Q: Why use intermediate S3 file?**  
A: It's reliable, has no size limits, and persists between tasks.

**Q: Can I skip the intermediate file?**  
A: Only if your data is very small (< 10 KB). Otherwise, use S3.

**Q: How do I add more tasks?**  
A: Create new PythonOperator and add to dependency chain:
```python
fetch_task >> produce_task >> new_task >> consume_store_task
```

**Q: How do I schedule this to run daily?**  
A: Change `schedule='@daily'` in the DAG definition.

---

## 📄 License

This project is for educational purposes.
