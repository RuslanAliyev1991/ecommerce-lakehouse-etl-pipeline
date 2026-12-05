#!/bin/bash

#service docker start

read -p "Enter up/down (or down -v):" status

if [ $status = "up" ]; then
	docker network create networkE_CommerceOrders_project 2>/dev/null || true
	echo "networkE_CommerceOrders_project is created"
	echo "containers up..."
	docker compose -f ./airflow/docker-compose.yml up -d
	docker compose -f ./kafka/docker-compose.yml up -d
	#docker compose -f ./debezium/docker-compose.yml up -d
	docker compose -f ./source/docker-compose.yml up -d
	docker compose -f ./spark/docker-compose.yml up -d
	docker compose -f ./minio/docker-compose.yml up -d
	docker volume prune -f
	
	echo "up success"

elif [ $status = "down" ]; then
	echo "containers down..."
	docker compose -f ./airflow/docker-compose.yml down
	docker compose -f ./kafka/docker-compose.yml down
	#docker compose -f ./debezium/docker-compose.yml down
	docker compose -f ./source/docker-compose.yml down
	docker compose -f ./spark/docker-compose.yml down
	docker compose -f ./minio/docker-compose.yml down
	docker volume prune -f
	echo "down success"
	docker network rm networkE_CommerceOrders_project 2>/dev/null || true
	echo "networkE_CommerceOrders_project is removed"

else
    echo "containers down -v..."
	docker compose -f ./airflow/docker-compose.yml down -v
	docker compose -f ./kafka/docker-compose.yml down -v
	#docker compose -f ./debezium/docker-compose.yml down -v
	docker compose -f ./source/docker-compose.yml down -v
	docker compose -f ./spark/docker-compose.yml down -v
	docker compose -f ./minio/docker-compose.yml down -v
	docker volume prune -f
	echo "down -v success"
	docker network rm networkE_CommerceOrders_project 2>/dev/null || true
	echo "networkE_CommerceOrders_project is removed"
fi
