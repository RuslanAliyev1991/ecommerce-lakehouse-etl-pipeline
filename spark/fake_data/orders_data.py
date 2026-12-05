import random, uuid, time, topics, json, test
from datetime import datetime, timedelta
from confluent_kafka import Producer

def generate_initial_data():
    user_ids = [u["id"] for u in test.get_kafka_data_list("UbuntuDesktop:8050", "users_topic", 0)]
    product_ids = [p["p_id"] for p in test.get_kafka_data_list("UbuntuDesktop:8050", "products_topic", 0)]
    statuses = ['COMPLETED', 'PENDING', 'CANCELLED', 'REFUNDED', 'completed_lowercase']
    start_date = datetime.now() - timedelta(days=30)
    start_time = time.time()
    duration_seconds = 20
    print("Orders generator baslatildi...")
    topics.create_topic_if_not_exists("orders_topic")
    time.sleep(1)
    producer = Producer(topics.config)
    print("Mesajlar gonderilir (Dayandirmaq ucun Ctrl+C)...")
    while True:
        if time.time() - start_time > duration_seconds:
            print("Zaman doldu. Dovr sonlandirilir...")
            break
        o_id = str(uuid.uuid4())
        u_id = random.choice(user_ids)
        p_id = random.choice(product_ids)
        qty = random.randint(1, 5)
        amount = round(qty * random.uniform(10.0, 300.0), 2)
        if random.random() < 0.02:
            amount = -1 * amount
        status = random.choice(statuses)
        random_seconds = random.randint(0, 30 * 86400)
        c_at = start_date + timedelta(seconds=random_seconds)
        u_at = c_at + timedelta(hours=random.randint(1, 12))
        order_dict_data = {
            "o_id": o_id,
            "u_id": u_id,
            "p_id": p_id,
            "qty": qty,
            "amount": amount,
            "status": status,
            "c_at": c_at,
            "u_at": u_at
        }
        producer.produce(
            topic="orders_topic",
            value=json.dumps(order_dict_data, default=str).encode('utf-8'),
            callback=topics.delivery_report
        )       
        producer.flush()
        time.sleep(3)


generate_initial_data()