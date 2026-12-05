import uuid, time, random, test, topics, json, datetime, sys
from confluent_kafka import Producer, Consumer, TopicPartition

topic_name=str(sys.argv[1])
conf = {
    'bootstrap.servers': 'UbuntuDesktop:8050',
    'group.id': f'temp-{topic_name}-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
}

categories = ['Electronics', 'Clothing', 'Home & Kitchen', 'Books', 'Toys']
first_names = ["Elvin", "Leyla", "Rashad", "Anar", "Nigar", "Samir", "Farid", "Gunel"]
last_names = ["Aliyev", "Hasanov", "Mammadov", "Huseynov", "Kərimov"]

start_time = time.time()
duration_seconds = 10

c = Consumer(conf)
producer = Producer(topics.config)
tp = TopicPartition(topic_name, 0)
low, high = c.get_watermark_offsets(tp)
last_offset = high - 3
target_tp = TopicPartition(topic_name, 0, last_offset)
c.assign([target_tp])
if topic_name=="users_topic":
    while True:
        msg = c.poll(timeout=1.0)
        if time.time() - start_time > duration_seconds:
            print("Zaman doldu. Dovr sonlandirilir...")
            c.close()
            break
        if msg is None:
            continue
        else:
            u_id = (json.loads(msg.value().decode('utf-8'))).get('id')
            fname = random.choice(first_names)
            lname = random.choice(last_names)
            if random.random() < 0.15:
                fname = f"  {fname}!!! "
            full_name = f"{fname} {lname}"
            email = f"{fname.strip().lower().replace('!', '')}.{lname.lower()}@example.com"
            if random.random() < 0.05:
                email = "invalid_email_format"
            phone = f"+994-50-{random.randint(100, 999)}-{random.randint(10, 99)}-{random.randint(10, 99)}"
            update_dict_data = {
                "id": u_id,
                "full_name": full_name,
                "email": email,
                "phone": phone,
                "created_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
            producer.produce(
                topic=topic_name,
                value=json.dumps(update_dict_data, default=str).encode('utf-8'),
                callback=topics.delivery_report
            )       
        producer.flush()
        time.sleep(3)
else:
    while True:
        msg = c.poll(timeout=1.0)
        if time.time() - start_time > duration_seconds:
            print("Zaman doldu. Dovr sonlandirilir...")
            c.close()
            break
        if msg is None:
            continue
        else:
            p_id = (json.loads(msg.value().decode('utf-8'))).get('p_id')
            p_name = (json.loads(msg.value().decode('utf-8'))).get('p_name')
            cat = random.choice(categories)
            price = round(random.uniform(10.0, 500.0), 2)
            products_dict = json.loads(msg.value().decode('utf-8'))
            update_dict_data = {
                "p_id": p_id,
                "p_name": p_name,
                "categories": cat,
                "price": price,
                "created_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
            producer.produce(
                topic=topic_name,
                value=json.dumps(update_dict_data, default=str).encode('utf-8'),
                callback=topics.delivery_report
            )       
        producer.flush()
        time.sleep(3)





