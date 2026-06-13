from airflow.sdk import dag, task
import os 
@dag(
    dag_id="second_orchestrate_dag",
)
def second_orchestrate_dag():
    
    @task.python
    def task_1():
        print("Hello from task 1")
        
    @task.python
    def task_2():
        print("Hello from task 2")
        
    @task.python
    def task_3():
    # Ensure the directory exists
        os.makedirs(os.path.dirname("/opt/airflow/logs/data"), exist_ok=True)

        # Simulate data fetching by writing to a file
        with open("/opt/airflow/logs/data/output_2.txt", 'w') as f:
            f.write(f"Data processed successfully")
        
    t1 = task_1()
    t2 = task_2()
    t3 = task_3()
    
    t1 >> t2 >> t3
    
second_orchestrate_dag()