import random, uuid, time, topics, json
from datetime import datetime, timedelta
from confluent_kafka import Producer

def generate_initial_data():
    first_names = ["Elvin", "Leyla", "Rashad", "Anar", "Nigar", "Samir", "Farid", "Gunel"]
    last_names = ["Aliyev", "Hasanov", "Mammadov", "Huseynov", "Kərimov"]
    start_time = time.time()
    duration_seconds = 20
    print("Users generator baslatildi...")
    topics.create_topic_if_not_exists("users_topic")
    time.sleep(1)
    producer = Producer(topics.config)
    print("Mesajlar gonderilir (Dayandirmaq ucun Ctrl+C)...")
    while True:
        if time.time() - start_time > duration_seconds:
            print("Zaman doldu. Dovr sonlandirilir...")
            break

        u_id = str(uuid.uuid4())
        fname = random.choice(first_names)
        lname = random.choice(last_names)
        if random.random() < 0.15:
            fname = f"  {fname}!!! "
        
        full_name = f"{fname} {lname}"
        email = f"{fname.strip().lower().replace('!', '')}.{lname.lower()}@example.com"
        if random.random() < 0.05:
            email = "invalid_email_format"

        phone = f"+994-50-{random.randint(100, 999)}-{random.randint(10, 99)}-{random.randint(10, 99)}"
        created_at = datetime.now() - timedelta(days=random.randint(30, 60))
        user_dict_data = {
            "id": u_id,
            "full_name": full_name,
            "email": email,
            "phone": phone,
            "created_at": created_at
        }
        producer.produce(
            topic="users_topic",
            value=json.dumps(user_dict_data, default=str).encode('utf-8'),
            callback=topics.delivery_report
        )       
        producer.flush()
        time.sleep(3)

generate_initial_data()