import os
import json

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSink, KafkaRecordSerializationSchema
from pyflink.table import StreamTableEnvironment

JARS_DIR = os.path.abspath(os.environ.get("JARS_DIR", "./jars"))
BROKER = "127.0.0.1:9092"
PG_URL = "jdbc:postgresql://localhost:5432/testdb"
PG_USER = "postgres"
PG_PASSWORD = "postgres"

KAFKA_JAR = f"file://{JARS_DIR}/flink-sql-connector-kafka-4.0.1-2.0.jar"
JDBC_CORE_JAR = f"file://{JARS_DIR}/flink-connector-jdbc-core-4.0.0-2.0.jar"
JDBC_PG_JAR = f"file://{JARS_DIR}/flink-connector-jdbc-postgres-4.0.0-2.0.jar"
PG_JAR = f"file://{JARS_DIR}/postgresql-42.7.4.jar"


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.add_jars(KAFKA_JAR, JDBC_CORE_JAR, JDBC_PG_JAR, PG_JAR)
    t_env = StreamTableEnvironment.create(env)

    t_env.execute_sql(f"""
        CREATE TABLE iot_events (
            device_type_id INT,
            temperature DOUBLE,
            humidity DOUBLE,
            event_time TIMESTAMP(3),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND,
            proc_time AS PROCTIME()
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'iot-events',
            'properties.bootstrap.servers' = '{BROKER}',
            'properties.group.id' = 'iot-flink',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'ISO-8601',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE device_types (
            id INT,
            type_name STRING,
            PRIMARY KEY (id) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{PG_URL}',
            'table-name' = 'device_types',
            'username' = '{PG_USER}',
            'password' = '{PG_PASSWORD}',
            'driver' = 'org.postgresql.Driver'
        )
    """)

    t_env.create_temporary_view("enriched", t_env.sql_query("""
        SELECT e.device_type_id, d.type_name, e.event_time, e.temperature, e.humidity
        FROM iot_events AS e
        JOIN device_types FOR SYSTEM_TIME AS OF e.proc_time AS d
          ON e.device_type_id = d.id
    """))

    result_table = t_env.sql_query("""
        SELECT
            window_start,
            type_name,
            AVG(temperature)          AS avg_temperature,
            PERCENTILE(humidity, 0.5) AS median_humidity
        FROM TABLE(
            TUMBLE(TABLE enriched, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
        )
        GROUP BY window_start, window_end, type_name
    """)

    result_ds = t_env.to_data_stream(result_table)

    def to_json(row):
        out = {
            "window_time": row[0].strftime("%H:%M"),
            "device_type": row[1],
            "avg_temperature": round(float(row[2]), 2),
            "median_humidity": round(float(row[3]), 2),
        }
        return json.dumps(out, ensure_ascii=False)

    json_ds = result_ds.map(to_json, output_type=Types.STRING())

    record_serializer = KafkaRecordSerializationSchema.builder() \
        .set_topic("iot-aggregates") \
        .set_value_serialization_schema(SimpleStringSchema()) \
        .build()
    sink = KafkaSink.builder() \
        .set_bootstrap_servers(BROKER) \
        .set_record_serializer(record_serializer) \
        .build()
    json_ds.sink_to(sink)

    print("Джоб запущен. Идёт обработка... (Ctrl+C для остановки)")
    env.execute("iot aggregation")


if __name__ == "__main__":
    main()
