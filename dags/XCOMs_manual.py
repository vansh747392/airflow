from airflow.sdk import dag, task

@dag(
    dag_id="XCOMs_dag_manual",
)
def XCOMs_dag_manual():
    
    @task.python
    def task_1(**kwargs):
        
        #Extracting 'ti' from kwargs to push data to XCOM manually
        ti = kwargs["ti"]
        
        print("Executing data .. This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key="fetched_data", value=fetched_data)
        
    @task.python
    def task_2(**kwargs):
        
        ti = kwargs["ti"]
        
        #pulliing XCOMs pushed by the first task
        fetched_data = ti.xcom_pull(task_ids="task_1", key="fetched_data")["data"]
        print(f"Fetched data in task 2: {fetched_data}")
        
        transformed_data = fetched_data + [6, 7, 8, 9, 10]
        transformed_data_dict = {"transformed_data": transformed_data}
        
        ti.xcom_push(key="transformed_data", value=transformed_data_dict)
        
    @task.python
    def task_3(**kwargs):
        ti = kwargs["ti"]
        load_data = ti.xcom_pull(task_ids="task_2", key="transformed_data")
        return load_data
    
    t1 = task_1()
    t2 = task_2()
    t3 = task_3()
    
    t1 >> t2 >> t3
        
    
XCOMs_dag_manual()