from airflow.sdk import dag, task

@dag(
    dag_id="parallel_task_decision",
)
def parallel_task_decision():
    
    @task.python
    def task_1(**kwargs):
        print("Extracting data....")
        ti = kwargs['ti']
        extracted_data = {"api_extracted_data": [1, 2, 3, 4, 5],
                          "db_extracted_data": [6, 7, 8, 9, 10],
                          "S3_extracted_data": [11, 12, 13, 14, 15],
                          "weekend_flag": "false"}
        ti.xcom_push(key="extracted_data", value=extracted_data)
                
    @task.python
    def task_2(**kwargs):
        ti = kwargs['ti']
        api_extracted_data = ti.xcom_pull(task_ids="task_1", key="extracted_data")["api_extracted_data"]
        print(f"Transforming API extracted data: {api_extracted_data}")
        transformed_api_data = [x * 2 for x in api_extracted_data]
        ti.xcom_push(key="transformed_api_data", value=transformed_api_data)
        
    @task.python
    def task_3(**kwargs):
        ti = kwargs['ti']
        db_extracted_data = ti.xcom_pull(task_ids="task_1", key="extracted_data")["db_extracted_data"]
        print(f"Transforming DB extracted data: {db_extracted_data}")
        transformed_db_data = [x * 3 for x in db_extracted_data]
        ti.xcom_push(key="transformed_db_data", value=transformed_db_data)
        
    @task.python
    def task_4(**kwargs):
        ti = kwargs['ti']
        s3_extracted_data = ti.xcom_pull(task_ids="task_1", key="extracted_data")["S3_extracted_data"]
        print(f"Transforming S3 extracted data: {s3_extracted_data}")
        transformed_s3_data = [x * 4 for x in s3_extracted_data]
        ti.xcom_push(key="transformed_s3_data", value=transformed_s3_data)
        
        
    #Creating the Decider Node
    @task.branch
    def decide_load(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids="task_1", key="extracted_data")["weekend_flag"]
        if weekend_flag == "true":
            return "no_load_task"
        else:
            return "load_data"
    
    @task.bash
    def load_data(**kwargs):
        print("Loading transformed data to destination...")
        api_data = kwargs['ti'].xcom_pull(task_ids="task_2", key="transformed_api_data")
        db_data = kwargs['ti'].xcom_pull(task_ids="task_3", key="transformed_db_data")
        s3_data = kwargs['ti'].xcom_pull(task_ids="task_4", key="transformed_s3_data")

        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"
    
    @task.bash
    def no_load_task(**kwargs):
        print("No data to load as it's weekend!")
        return "echo 'No data loaded due to weekend!'"
        
        
    t1 = task_1()
    t2 = task_2()
    t3 = task_3()
    t4 = task_4()
    load = load_data()
    no_load = no_load_task()
    
    t1 >> [t2, t3, t4] >> decide_load() >> [load, no_load]

parallel_task_decision()