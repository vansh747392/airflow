from airflow.sdk import dag, task

@dag(
    dag_id="first_dag",
)
def first_dag():
    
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
    
first_dag()