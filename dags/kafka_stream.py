from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime 

# setting up default arguments
default_args = {
    'owner': 'Test',
    'start_date': datetime(2025, 8, 24),
}

# fetch data from the api
def get_data():
    import requests 
    import logging

    url = 'https://randomuser.me/api/'
    try:
        res = requests.get(url)
        data = res.json()
        results = data.get('results')

        if not results:
            logging.warning("API returned empty results, skipping this iteration")
            return None 
        
        return results[0]
    except requests.exceptions.RequestException as e:
        raise Exception(f"Error fetching data from the api: {e}")

# format the data that we need 
def format_data(res):
    data = {}
    location = res['location']
    data['first_name'] = res['name']['first']
    data['last_name'] = res['name']['last']
    data['gender'] = res['gender']
    data['address'] = f"{str(location['street']['number'])} {location['street']['name']}, " \
                      f"{location['city']}, {location['state']}, {location['country']}"
    data['post_code'] = location['postcode']
    data['email'] = res['email']
    data['username'] = res['login']['username']
    data['dob'] = res['dob']['date']
    data['registered_date'] = res['registered']['date']
    data['phone'] = res['phone']
    data['picture'] = res['picture']['medium']

    return data

# stream this data to kafka
def stream_data():
    from kafka import KafkaProducer
    import json
    import time 
    import logging

    producer = KafkaProducer(
        bootstrap_servers = 'broker:29092',
        value_serializer = lambda x: json.dumps(x).encode('utf-8')
    )

    curr_time = time.time()

    while time.time() < curr_time + 60:
        try:  
            data = get_data()
            formatted_data = format_data(data)
            producer.send('user-info', formatted_data)
        except Exception as e:
            logging.error(f"Error during streaming: {e}")
            continue
        time.sleep(1)
    
    producer.flush()
    logging.info("Finished streaming task, all messages sent")

# dag setup
with DAG(
    'user_automation',
    default_args = default_args,
    schedule_interval = '@daily',
    catchup = False 
) as dag:
    stream_task = PythonOperator(
        task_id = 'stream_data_from_api',
        python_callable = stream_data
    )