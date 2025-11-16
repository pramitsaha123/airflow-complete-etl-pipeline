# Airflow Docker Demo Project

A comprehensive Apache Airflow demonstration project showcasing core features and best practices using Docker for easy setup and execution.

## 🎯 Project Overview

This project demonstrates essential Apache Airflow capabilities through a complete ETL pipeline with advanced features including:

- **ETL Pipeline**: Extract, Transform, and Load data workflows
- **Branching Logic**: Conditional task execution based on data quality
- **Parallel Processing**: Task groups for distributed regional data processing
- **Error Handling**: Retry logic and fault tolerance
- **Task Orchestration**: Complex task dependencies and scheduling
- **Bash Integration**: Running shell commands within workflows
- **Data Communication**: XCom for inter-task data passing

## 📦 Project Structure

```
airflow-docker/
├── docker-compose.yaml      # Docker services configuration
├── dags/
│   └── airflow_capabilities_demo.py  # Main DAG definition
├── config/
│   └── airflow.cfg          # Airflow configuration
├── logs/                    # Task execution logs
├── plugins/                 # Custom operators and plugins
├── env                      # Environment variables
└── README.md               # This file
```

## 🚀 Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Basic knowledge of Apache Airflow

### Installation & Setup

1. **Clone or navigate to the project directory:**
   ```bash
   cd c:\Users\prami\Work\PythonWorks\airflow-docker
   ```

2. **Start the Airflow services:**
   ```bash
   docker-compose up -d
   ```

3. **Access the Airflow Web UI:**
   - Open your browser and navigate to `http://localhost:8080`
   - Default credentials: `airflow` / `airflow`

4. **Enable the DAG:**
   - Toggle the `airflow_capabilities_demo` DAG to active state
   - Click the play button to trigger a manual run

## 📊 DAG Workflow Structure

```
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
```

## 🔧 Core Components & Demos

### Demo 1: Basic ETL Pipeline
Demonstrates fundamental data processing workflow:
- **Extract**: Simulates API data retrieval with sample user records
- **Transform**: Uses Pandas to clean, enrich, and calculate metrics (bonus, performance rating)
- **Load**: Outputs processed data summary with totals

**Key Concepts:**
- PythonOperator for custom logic
- XCom (cross-communication) for data passing between tasks
- Task dependencies with `>>` operator

### Demo 2: Branching & Conditional Logic
Shows dynamic workflow decisions:
- **Quality Check**: Analyzes data and routes to different report types
- Routing based on high-value sales count
- BranchPythonOperator for conditional task selection

**Key Concepts:**
- Conditional task execution
- Branch merging with trigger rules
- Dynamic pipeline decisions

### Demo 3: Task Groups (Parallel Processing)
Demonstrates concurrent task execution:
- Processes 4 geographic regions in parallel
- Simulates region-specific data processing
- Shows how TaskGroup organizes related tasks

**Key Concepts:**
- Parallel task execution
- Task grouping and hierarchies
- Concurrent performance optimization

### Demo 4: Error Handling & Retries
Showcases fault tolerance:
- Simulates task failures with 30% probability
- Automatic retry mechanism with exponential backoff
- Configurable retry delays

**Configuration:**
```python
'retries': 2,
'retry_delay': timedelta(seconds=10),
```

### Demo 5: Additional Features
- **Bash Operator**: Running shell commands within Airflow
- **File Sensor**: Monitoring external file events (optional)

## 📋 Requirements

```
apache-airflow
pandas
requests
```

Install with:
```bash
pip install apache-airflow pandas requests
```

Or use Docker (included in docker-compose.yaml)

## ⚙️ Configuration

### Default Arguments
- **Owner**: youtube_demo
- **Start Date**: 2024-01-01
- **Retries**: 2 attempts
- **Retry Delay**: 10 seconds
- **Schedule**: Daily (`@daily`)
- **Catchup**: Disabled

### Modify Configuration
Edit `config/airflow.cfg` or `docker-compose.yaml` to adjust:
- Database connections
- Email notifications
- Logging levels
- Executor type (Sequential vs Celery)

## 📈 Monitoring & Debugging

### Airflow Web UI Features
- **DAG View**: Visualize pipeline structure
- **Graph View**: See task dependencies
- **Tree View**: Monitor execution history
- **Logs**: Check task-specific output
- **Admin Panel**: Manage connections and variables

### View Logs
```bash
# View specific DAG logs
docker-compose logs -f airflow-webserver

# Access task logs
# Navigate to Web UI → DAG → Task Instance → Logs
```

### Common Issues

**Issue**: Tasks not appearing in Web UI
- **Solution**: Ensure DAG file is in `dags/` folder and syntax is correct

**Issue**: XCom data not transferring between tasks
- **Solution**: Verify task IDs match exactly in xcom_pull/push calls

**Issue**: Parallel tasks running sequentially
- **Solution**: Check Airflow executor configuration (may be using Sequential executor)

## 🔄 Customization

### Modify Data
Edit the `extract_data()` function to change sample data:
```python
data = {
    'users': [
        {'id': 1, 'name': 'Your Name', 'sales': 50000},
        # Add more records...
    ]
}
```

### Adjust Scheduling
Change the DAG schedule in the DAG definition:
```python
dag = DAG(
    'airflow_capabilities_demo',
    schedule='0 2 * * *',  # Run at 2 AM daily
    # ... other args
)
```

### Add New Tasks
```python
new_task = PythonOperator(
    task_id='new_task',
    python_callable=your_function,
    dag=dag,
)

# Add to pipeline
previous_task >> new_task >> next_task
```

## 📚 Learning Resources

### Airflow Documentation
- [Official Apache Airflow Docs](https://airflow.apache.org/)
- [Operators Reference](https://airflow.apache.org/docs/apache-airflow/stable/howto/operator/index.html)
- [Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

### Key Concepts
- **DAG**: Directed Acyclic Graph - the workflow definition
- **Task**: Individual unit of work
- **Operator**: Type of task (Python, Bash, SQL, etc.)
- **XCom**: Cross-communication for passing data between tasks
- **Trigger Rule**: Condition for task execution

## 🛑 Stopping Services

```bash
# Stop all services
docker-compose down

# Stop and remove volumes
docker-compose down -v
```

## 🤝 Contributing

Feel free to extend this demo with:
- Additional operators (SQL, Email, HTTP)
- Sensor examples
- Custom plugins
- More complex transformations

## 📝 License

This project is provided as a learning resource and demonstration.

## ❓ FAQ

**Q: How do I change the schedule?**
A: Modify the `schedule` parameter in the DAG definition (e.g., `'0 8 * * *'` for 8 AM daily)

**Q: Can I run tasks on specific dates?**
A: Use the "Backfill" feature in Airflow Web UI or CLI: `airflow dags backfill -s 2024-01-01 -e 2024-01-10 airflow_capabilities_demo`

**Q: How do I add environment variables?**
A: Add them to the `env` file and reference in tasks with `os.getenv('VAR_NAME')`

**Q: Can I scale to multiple workers?**
A: Yes! Change executor from Sequential to Celery in `airflow.cfg`

---

**Created**: November 16, 2025  
**Airflow Version**: 2.x  
**Status**: Demo/Educational Project
