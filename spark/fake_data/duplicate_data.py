import uuid, time, random, test, topics, json, datetime, sys
from confluent_kafka import Producer

topic_name=str(sys.argv[1])
print(f"(Duplicate) {topic_name} generator baslatildi...")
producer = Producer(topics.config)
print("Mesajlar gonderilir (Dayandirmaq ucun Ctrl+C)...")
for data in test.get_kafka_data_list("UbuntuDesktop:8050", topic_name, None):
    if topic_name=="users_topic":
        duplicate_dict_data = { 
            "id": data["id"],
            "full_name": data["full_name"],
            "email": data["email"],
            "phone": data["phone"],
            "created_at": data["created_at"]
        }
    else:
        duplicate_dict_data = {
            "p_id": data["p_id"],
            "p_name": data["p_name"],
            "categories": data["categories"],
            "price": data["price"],
            "created_at": data["created_at"]
        }
    producer.produce(
        topic=topic_name,
        value=json.dumps(duplicate_dict_data, default=str).encode('utf-8'),
        callback=topics.delivery_report
    )       
    producer.flush()
    time.sleep(3)