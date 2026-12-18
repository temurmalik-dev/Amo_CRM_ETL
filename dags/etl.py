from datetime import  timedelta
import pendulum

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"


with DAG(
    dag_id="amo_etl",
    description="AmoCRM -> Postgres ETL",
    start_date=pendulum.datetime(2025, 1, 1, tz="Asia/Tashkent"),
    schedule="15 5  * * *",  # har kuni soat 08:00
    catchup=False,
    default_args = {
        "owner": "temurmalik",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["amo", "etl"],
) as dag:

    companies = BashOperator(
        task_id="load_companies",
        bash_command=f"cd {PROJECT_DIR} && python companies.py",
    )

    contacts = BashOperator(
        task_id="load_contacts",
        bash_command=f"cd {PROJECT_DIR} && python contacts.py",
    )

    leads = BashOperator(
        task_id="load_leads",
        bash_command=f"cd {PROJECT_DIR} && python leads.py",
    )

    # companies va contacts parallel, keyin leads
    [companies, contacts, leads]