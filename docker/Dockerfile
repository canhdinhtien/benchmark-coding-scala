FROM bitnami/spark:3.5.0

USER root

WORKDIR /app

RUN mkdir -p /tmp/scalacodebench/datasets && \
    mkdir -p /tmp/spark-events && \
    chmod -R 777 /tmp/scalacodebench && \
    chmod -R 777 /tmp/spark-events

COPY target/scala-2.12/ScalaCodeBench-assembly-0.1.0.jar /app/benchmark.jar

USER 1001