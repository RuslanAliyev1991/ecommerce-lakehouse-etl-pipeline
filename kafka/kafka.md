## 1. List topics
```commandline
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
./bin/kafka-topics.sh --bootstrap-server localhost:8050 --list
```


## 2. Create a topic
```
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic topic1 --replication-factor 1 --partitions 3
./bin/kafka-topics.sh --bootstrap-server localhost:8050 --create --topic topic1 --replication-factor 2 --partitions 3
```

## 3. Describe a topic
```
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic topic1
./bin/kafka-topics.sh --bootstrap-server localhost:8050 --describe --topic topic1


kafka-1:/opt/kafka/bin$ ./kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic topic1
Topic: topic1   TopicId: PnHFvGFjT6y1Ox_qrONbsA PartitionCount: 3       ReplicationFactor: 1    Configs: min.insync.replicas=2
        Topic: topic1   Partition: 0    Leader: 1       Replicas: 1     Isr: 1
        Topic: topic1   Partition: 1    Leader: 2       Replicas: 2     Isr: 2
        Topic: topic1   Partition: 2    Leader: 3       Replicas: 3     Isr: 3
```



## 4. Delete a topic
./bin/kafka-topics.sh --bootstrap-server localhost:8050 --delete --topic users_topic
```

## 5. Try to create a topic with replication-factor 4
```
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic topic1 --replication-factor 4 --partitions 3
```

## 6. Increase partitions
```commandline
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic topic1 --partitions 5 
```

## 7. Producer 


In terminal-1 :
```
/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-2:9092 --topic products_topic
./bin/kafka-console-producer.sh --bootstrap-server localhost:8050 --topic products_topic

hello


```


## 8. Consumer

In terminal-2:
```
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka-2:9092 --topic products_topic --from-beginning

./bin/kafka-console-consumer.sh --bootstrap-server localhost:8050 --topic products_topic --from-beginning
./bin/kafka-console-consumer.sh --bootstrap-server localhost:8050 --topic topic1



```

## 9. Producing messages with key 

```
/opt/kafka/bin/kafka-console-producer.sh \
--bootstrap-server localhost:9092 \
--topic topic1 \
--property parse.key=true \
--property key.separator=,

```

## 10. Consuming messages with key 
Terminal-2
```
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic topic1 --property print.key=true
```



## 11. Producer
In **terminal-1** start producer
```
/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic topic1
```

## 12. Consumer-1,2,3
In **terminal-2, 3, and 4** start consumer under a group name
```
/opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server localhost:9092 \
--topic topic1 \
--group group1 \
--property print.partition=true \
--property print.key=true

