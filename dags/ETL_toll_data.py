
from airflow import DAG
from datetime import datetime, timedelta
from airflow.providers.standard.operators.bash import BashOperator


# Define the default_args dictionary to specify the default parameters for the DAG and its tasks
default_args = {
    'owner': 'Amin Safout Ali',
    'start_date': datetime(2026, 4, 20),
    'email': 'aminsafoutali@gmail.com',
    'email_on_failure': True,
    'email_on_retry': True,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG with the specified parameters
dag = DAG(
    'ETL_toll_data',
    default_args=default_args,
    description='Apache Airflow Final Assignment',
    schedule=timedelta(days=1),
)

# Create a BashOperator task to unzip the data file
unzip_data = BashOperator(
    task_id='unzip_data',
    bash_command='tar -xzf /usr/local/airflow/dags/finalassignment/tolldata.tgz -C /usr/local/airflow/dags/finalassignment/raw/',
    dag=dag,
)

# Create a task named extract_data_from_csv to extract the fields Rowid, Timestamp, Anonymized Vehicle number, 
# and Vehicle type from the vehicle-data.csv file and save them into a file named csv_data.csv.
extract_data_from_csv = BashOperator(
    task_id='extract_data_from_csv',
    bash_command='cut -d"," -f1,2,3,4 /usr/local/airflow/dags/finalassignment/raw/vehicle-data.csv > \
            /usr/local/airflow/dags/finalassignment/staging/csv_data.csv',
    dag=dag,
)

# Create a task named extract_data_from_tsv to extract the fields Number of axles, Tollplaza id, 
# and Tollplaza code from the tollplaza-data.tsv file and save it into a file named tsv_data.csv.
extract_data_from_tsv = BashOperator(
    task_id='extract_data_from_tsv',
    bash_command="cut -f5,6,7 /usr/local/airflow/dags/finalassignment/raw/tollplaza-data.tsv | tr '\t' ',' > \
        /usr/local/airflow/dags/finalassignment/staging/tsv_data.csv",
    dag=dag,
)


# Create a task named extract_data_from_fixed_width to extract the fields Type of Payment code, and Vehicle Code from the fixed width file 
# payment-data.txt and save it into a file named fixed_width_data.csv.
extract_data_from_fixed_width = BashOperator(
    task_id='extract_data_from_fixed_width',
    bash_command='awk \'{print $10 "," $11}\' /usr/local/airflow/dags/finalassignment/raw/payment-data.txt > \
        /usr/local/airflow/dags/finalassignment/staging/fixed_width_data.csv',
    dag=dag,
)

# Create a task named consolidate_data to consolidate data extracted from previous tasks. 
# This task should create a single csv file named extracted_data.csv by combining data from the following files:
# csv_data.csv, tsv_data.csv, and fixed_width_data.csv. The fields in the consolidated file should be separated by a # symbol.
consolidate_data = BashOperator(
    task_id='consolidate_data',
    bash_command='paste -d "," \
        <(tr -d "\\r" < /usr/local/airflow/dags/finalassignment/staging/csv_data.csv) \
        <(tr -d "\\r" < /usr/local/airflow/dags/finalassignment/staging/tsv_data.csv) \
        <(tr -d "\\r" < /usr/local/airflow/dags/finalassignment/staging/fixed_width_data.csv) \
        > /usr/local/airflow/dags/finalassignment/staging/extracted_data.csv',
    dag=dag,
)

# Create a task named transform_data to transform the vehicle_type field in extracted_data.csv into capital letters and save it into 
# a file named transformed_data.csv in the staging directory.
transform_data = BashOperator(
    task_id='transform_data',
    bash_command= 'tr "[a-z]" "[A-Z]" < /tmp/extracted_data.csv > \
        /usr/local/airflow/dags/finalassignment/transformed/transformed_data.csv',
    dag=dag,
)


unzip_data >> [extract_data_from_csv >> extract_data_from_tsv >> extract_data_from_fixed_width] >> consolidate_data >> transform_data
