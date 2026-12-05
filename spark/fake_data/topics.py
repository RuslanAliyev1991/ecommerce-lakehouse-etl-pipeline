from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer
import time, json

config = {'bootstrap.servers': 'UbuntuDesktop:8050,UbuntuDesktop:8060'}
def create_topic_if_not_exists(topic_name):
    admin_client = AdminClient(config)
    metadata = admin_client.list_topics(timeout=5)
    if topic_name not in metadata.topics:
        print(f"'{topic_name}' tapilmadi. Yaradilir...")
        new_topic = NewTopic(topic_name, num_partitions=1, replication_factor=2)
        fs = admin_client.create_topics([new_topic])
        for topic, f in fs.items():
            try:
                f.result()
                print(f"Topic '{topic}' ugurla yaradildi. f-in deyeri: {f}")
            except Exception as e:
                print(f"Yaradilma xetasi: {e}")
    else:
        print(f"Topic '{topic_name}' artiq movcuddur.")


"""  PRODUCER  """

def delivery_report(err, msg):
    if err is not None:
        print(f'Mesaj gonderile bilmedi: {err}')
    else:
        print(f'Mesaj catdi: {msg.topic()} [{msg.partition()}]')

def start_producer(topic_name):
    producer = Producer(config)
    print("Mesajlar gonderilir (Dayandirmaq ucun Ctrl+C)...")
    try:
        count = 1
        while True:
            data = {
                'id': count,
                'status': 'active',
                'timestamp': time.time()
            }
            
            # JSON-a cevirib gonderirik
            producer.produce(
                topic=topic_name,
                value=json.dumps(data).encode('utf-8'), 
                callback=delivery_report
            )       
            producer.flush()
            count += 1
            time.sleep(5) # 4 saniye gozle
            
    except KeyboardInterrupt:
        print("Producer dayandirildi.")