from airflow.sdk import dag, task

@dag(
    dag_id="XCOMs_dag_auto",
)
def XCOMs_dag_auto():
    
    @task.python
    def task_1():
        print("Executing data .. This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data
        
    @task.python
    def task_2(data:dict):
        fetched_data = data["data"]
        transformed_data = fetched_data + [6, 7, 8, 9, 10]
        transformed_data_dict = {"transformed_data": transformed_data}
        return transformed_data_dict
        
    @task.python
    def task_3(data:dict):
        load_data = data
        return load_data
        
    t1 = task_1()
    t2 = task_2(t1)
    t3 = task_3(t2)
    
    
XCOMs_dag_auto()