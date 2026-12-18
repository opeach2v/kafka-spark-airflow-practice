#!/bin/bash
set -e

project_dir="$(cd -- "$(dirname -- "$0")/.." && pwd)"

exec docker compose --project-directory "$project_dir" run --rm --no-deps --entrypoint /bin/sh \
    --volume "$project_dir/spark_stream.py:/tmp/spark_stream.py:ro" \
    --volume /tmp/checkpoint:/tmp/checkpoint \
    --env KAFKA_BOOTSTRAP_SERVERS=broker:29092 \
    --env CASSANDRA_HOST=cassandra_db \
    spark-worker -ec '
        python3 -m pip --disable-pip-version-check --no-cache-dir install --quiet \
            --target /tmp/spark-python-deps cassandra-driver==3.30.1
        export PYTHONPATH="/tmp/spark-python-deps${PYTHONPATH:+:$PYTHONPATH}"
        exec /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
            --conf spark.jars.ivy=/tmp/spark-ivy \
            --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
            /tmp/spark_stream.py
    '
