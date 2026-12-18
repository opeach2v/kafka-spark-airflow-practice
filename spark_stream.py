import logging
import os
import sys
from datetime import datetime
from pathlib import Path

if __name__ == '__main__':
    spark_venv = Path(__file__).resolve().parent / '.venv-spark'
    spark_python = spark_venv / 'bin' / 'python3'
    if spark_python.is_file() and Path(sys.prefix).resolve() != spark_venv.resolve():
        os.environ['PATH'] = f'{spark_python.parent}{os.pathsep}{os.environ.get("PATH", "")}'
        os.execv(spark_python, [str(spark_python), *sys.argv])

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, concat_ws, from_json, regexp_replace, sha2
from pyspark.sql.types import StringType, StructField, StructType

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
CASSANDRA_HOST = os.getenv('CASSANDRA_HOST', 'localhost')

def create_keyspace(session):
    session.execute("""
            CREATE KEYSPACE IF NOT EXISTS spark_streams
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
        """)
    print("Keyspace crated successfully!")


def create_table(session):
    session.execute("""
            CREATE TABLE IF NOT EXISTS spark_streams.created_users (
                id UUID PRIMARY KEY,
                first_name TEXT,
                last_name TEXT,
                gender TEXT,
                address TEXT,
                postcode TEXT,
                email TEXT,
                username TEXT,
                registered_date TEXT,
                phone TEXT,
                picture TEXT
            )
        """)
    
    print("Table created successfully!")
    
    
def insert_data(session, **kwargs):
    print("interting date...")
    
    user_id = kwargs.get('id')
    first_name = kwargs.get('first_name')
    last_name = kwargs.get('last_name')
    gender = kwargs.get('gender')
    address = kwargs.get('address')
    postcode = kwargs.get('postcode')
    email = kwargs.get('email')
    username = kwargs.get('username')
    dob = kwargs.get('dob')
    registered_date = kwargs.get('registered_date')
    phone = kwargs.get('phone')
    picture = kwargs.get('phone')
    
    try:
        session.execute("""
                INSERT INTO spark_streams.created_users(id, first_name, last_name, gender, address, postcode,
                    email, username, dob, registered_date, phone, picture)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """), (user_id, first_name, last_name, gender, address, postcode,
                    email, username, dob, registered_date, phone, picture)
        logging.info(f"Data inserted for {first_name} {last_name}")
        
    except Exception as e:
        logging.error(f"could not insert data due to {e}")
    
    
def create_spark_connection():
    s_conn = None
    
    try:
        s_conn = SparkSession.builder\
            .appName('SparkDataStreaming') \
            .config(
                'spark.jars.packages',
                'com.datastax.spark:spark-cassandra-connector_2.12:3.5.1,'
                'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10',
            ) \
            .config('spark.cassandra.connection.host', CASSANDRA_HOST) \
            .getOrCreate()
            
        s_conn.sparkContext.setLogLevel("ERROR")
        logging.info("Spark connection created successfully!")
    except Exception as e:
        logging.error(f"Couldn't create the spark session due to exception {e}")

    return s_conn


def connect_to_kafka(spark_conn):
    spark_df = None
    try:
        spark_df = spark_conn.readStream \
            .format('kafka')\
            .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS)\
            .option('subscribe', 'users_created')\
            .option('startingOffsets', 'earliest')\
            .load()
        logging.info("kafka dataframe created successfully")
    except Exception as e:
        logging.warning(f"kafka dataframe could not be created because: {e}")
        
    return spark_df


def create_cassandra_connection():
    session = None
    try:
        #connecting to the cassandra cluster
        cluster = Cluster([CASSANDRA_HOST])
    
        cas_session = cluster.connect()
        return cas_session
    except Exception as e:
        logging.error(f"Could not create cassandra connection due to {e}")
        return session
    
    
def create_selection_df_from_kafka(spark_df):
    schema = StructType([
        StructField("id", StringType(), False),
        StructField("first_name", StringType(), False),
        StructField("last_name", StringType(), False),
        StructField("gender", StringType(), False),
        StructField("address", StringType(), False),
        StructField("postcode", StringType(), False),
        StructField("email", StringType(), False),
        StructField("username", StringType(), False),
        StructField("registered_date", StringType(), False),
        StructField("phone", StringType(), False),
        StructField("picture", StringType(), False),
    ])
    
    # Keep the same Cassandra key when Spark retries a Kafka record.
    kafka_hash = sha2(concat_ws(':', col('topic'), col('partition'), col('offset')), 256)
    kafka_id = regexp_replace(kafka_hash, r'^(.{8})(.{4})(.{4})(.{4})(.{12}).*$', '$1-$2-$3-$4-$5')
    sel = (spark_df.select(from_json(col('value').cast('string'), schema).alias('data'), kafka_id.alias('kafka_id'))
           .select('data.*', 'kafka_id')
           .withColumn('id', coalesce(col('id'), col('kafka_id')))
           .drop('kafka_id'))
    print(sel)
    
    return sel


if __name__ == "__main__":
    # create spark connection
    spark_conn = create_spark_connection()
    
    if spark_conn is not None:
        # connect to kafka with spark connection
        spark_df = connect_to_kafka(spark_conn)
        selection_df = create_selection_df_from_kafka(spark_df)
        session = create_cassandra_connection()
        
        if session is not None:
            create_keyspace(session)
            create_table(session)
            # insert_data(session)
            
            streaming_query = (selection_df.writeStream.format("org.apache.spark.sql.cassandra")
                                .option('checkpointLocation', '/tmp/checkpoint')
                                .option('keyspace', 'spark_streams')
                                .option('table', 'created_users')
                                .start())
            streaming_query.awaitTermination()
