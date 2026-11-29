# Tạo lần lượt các namespace + các bảng tương ứng
# từ bronze --> silver --> gold --> speed
from airflow.sdk import DAG, chain
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime, timedelta

DDL_DIR = "/opt/airflow/jobs/ddl"
SPARK_SUBMIT = "spark-submit --conf spark.cores.max=2 --conf spark.executor.memory=1500m"
LAYERS = ["bronze", "silver", "gold", "speed"] # thứ tự trong list = thứ tự chạy
with DAG(
    dag_id="init_lakehouse_tables",
    description="Initialize bronze, silver, gold and speed tables",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["lakehouse", "ddl"]
) as dag:

# Cách 1: Tạo các task riêng biệt
    # Các task thực hiện chức năng tạo bảng trên lakehouse
    create_bronze = BashOperator(
        task_id="create_bronze",
        bash_command=f"{SPARK_SUBMIT} {DDL_DIR}/bronze.py"
    )
    create_silver = BashOperator(
        task_id="create_silver",
        bash_command=f"{SPARK_SUBMIT} {DDL_DIR}/silver.py"
    )
    create_gold = BashOperator(
        task_id="create_gold",
        bash_command=f"{SPARK_SUBMIT} {DDL_DIR}/gold.py"
    )
    create_speed = BashOperator(
        task_id="create_speed",
        bash_command=f"{SPARK_SUBMIT} {DDL_DIR}/speed.py"
    )
    create_bronze >> create_silver >> create_gold >> create_speed


# Cách 2: Sử dụng vòng lặp
    # tasks = [
    #     BashOperator(
    #         task_id = f"create_{layer}",
    #         bash_command=f"{SPARK_SUBMIT} {DDL_DIR}/{layer}.py"
    #     )
    #     for layer in LAYERS
    # ]
    # chain(*tasks)