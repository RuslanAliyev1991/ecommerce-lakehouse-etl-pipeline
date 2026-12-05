import uuid, time, random, test, topics, json, datetime
from confluent_kafka import Producer

def generate_initial_data():
    categories = ['Electronics', 'Clothing', 'Home & Kitchen', 'Books', 'Toys']
    start_time = time.time()
    duration_seconds = 20
    print("Products generator baslatildi...")
    topics.create_topic_if_not_exists("products_topic")
    time.sleep(1)
    producer = Producer(topics.config)
    i=test.get_last_product_id("UbuntuDesktop:8050", "products_topic")
    print("Mesajlar gonderilir (Dayandirmaq ucun Ctrl+C)...")
    while True:
        i+=1
        if time.time() - start_time > duration_seconds:
            print("Zaman doldu. Dovr sonlandirilir...")
            break
        p_id = f"PROD-{i:03d}"
        p_name = f"Product {i}"
        cat = random.choice(categories)
        price = round(random.uniform(10.0, 500.0), 2)
        producer_dict_data = {
            "p_id": p_id,
            "p_name": p_name,
            "categories": cat,
            "price": price,
            "created_at": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        producer.produce(
            topic="products_topic",
            value=json.dumps(producer_dict_data, default=str).encode('utf-8'),
            callback=topics.delivery_report
        )       
        producer.flush() 
        time.sleep(3)

generate_initial_data()