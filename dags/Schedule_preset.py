from airflow.sdk import dag, task
from datetime import datetime

@dag(
    dag_id="Schedule_preset_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    is_paused_upon_creation=False,
    catchup=True,
)
def Schedule_preset_dag():
    
    @task.python
    def task_1():
        print("Hello from task 1")
        
    @task.python
    def task_2():
        print("Hello from task 2")
        
    @task.python
    def task_3():
        print("Hello from task 3")
        
    t1 = task_1()
    t2 = task_2()
    t3 = task_3()
    
    t1 >> t2 >> t3
    
Schedule_preset_dag()