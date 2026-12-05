import json
from confluent_kafka import Consumer, TopicPartition

def get_kafka_data_list(bootstrap_servers, topic_name, offset):
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': f'temp-{topic_name}-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
    c = Consumer(conf)
    #c.subscribe([topic_name])
    if offset is None:
        #c.subscribe([topic_name])
        tp = TopicPartition(topic_name, 0)  # 0-ci partition
        low, high = c.get_watermark_offsets(tp)
        last_offset = high - 2
        target_tp = TopicPartition(topic_name, 0, last_offset)
    else:
        target_tp = TopicPartition(topic_name, 0, offset) # 0-ci ofsettden baslayiriq herdefe
    c.assign([target_tp])
    empty_polls = 0
    if topic_name=="users_topic":
        users_list=list()
        while True:
            msg = c.poll(timeout=1.0)
            if msg is None:
                empty_polls+=1
                if empty_polls>3:
                    c.close()
                    break
                continue
            else:
                empty_polls=0
                users_dict = json.loads(msg.value().decode('utf-8'))
                users_list.append(users_dict)
        return users_list
    else:
        products_list=list()
        while True:
            msg = c.poll(timeout=1.0)
            if msg is None:
                empty_polls+=1
                if empty_polls>3:
                    c.close()
                    break
                continue
            else:
                empty_polls=0
                products_dict = json.loads(msg.value().decode('utf-8'))
                products_list.append(products_dict)
        return products_list



def get_last_product_id(bootstrap_servers, topic_name):
    conf = {
        'bootstrap.servers': bootstrap_servers,
        'group.id': 'temp-product_id-group', 
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    }
    consumer = Consumer(conf)
    #consumer.subscribe([topic_name])
    tp = TopicPartition(topic_name, 0)
    low, high = consumer.get_watermark_offsets(tp)
    if high <= low:
        consumer.close()
        return 0
    last_offset = high - 1
    target_tp = TopicPartition(topic_name, 0, last_offset)
    consumer.assign([target_tp])
    msg = consumer.poll(timeout=3.0)
    consumer.close()
    if msg is None:
        return 0
    elif msg.error():
        print(f'Kafka xətası: {msg.error()}')
        return 0
    """
    Kafkadan gələn məlumat bu mərhələlərdən keçir:
        msg.value() -> Xam baytlar gəlir (b'{"p_id": "1"}')
        .decode('utf-8') -> Mətnə çevrilir ('{"p_id": "1"}')
        json.loads(...) -> Python lüğətinə (dict) çevrilir ({"p_id": "1"})
    """
    data = json.loads(msg.value().decode())
    return int((data.get('p_id')).split('-')[1])