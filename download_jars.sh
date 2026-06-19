#!/usr/bin/env bash
set -e
mkdir -p jars && cd jars

M2="https://repo1.maven.org/maven2"

wget -nc "$M2/org/apache/flink/flink-sql-connector-kafka/4.0.1-2.0/flink-sql-connector-kafka-4.0.1-2.0.jar"
wget -nc "$M2/org/apache/flink/flink-connector-jdbc-core/4.0.0-2.0/flink-connector-jdbc-core-4.0.0-2.0.jar"
wget -nc "$M2/org/apache/flink/flink-connector-jdbc-postgres/4.0.0-2.0/flink-connector-jdbc-postgres-4.0.0-2.0.jar"
wget -nc "$M2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"

ls -1
