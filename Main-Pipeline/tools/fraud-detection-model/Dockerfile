FROM spark:3.5.8-python3

ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

USER root
WORKDIR /app

RUN set -eux; \
    repo="https://repo1.maven.org/maven2"; \
    for jar_path in \
      "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar" \
      "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar" \
      "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar" \
      "com/google/code/findbugs/jsr305/3.0.0/jsr305-3.0.0.jar" \
      "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
      "org/apache/hadoop/hadoop-client-runtime/3.3.4/hadoop-client-runtime-3.3.4.jar" \
      "org/apache/hadoop/hadoop-client-api/3.3.4/hadoop-client-api-3.3.4.jar" \
      "commons-logging/commons-logging/1.1.3/commons-logging-1.1.3.jar" \
      "org/lz4/lz4-java/1.8.0/lz4-java-1.8.0.jar" \
      "org/xerial/snappy/snappy-java/1.1.10.5/snappy-java-1.1.10.5.jar" \
      "org/slf4j/slf4j-api/2.0.7/slf4j-api-2.0.7.jar"; \
    do \
      target="/opt/spark/jars/${jar_path##*/}"; \
      if [ ! -f "${target}" ]; then \
        python3 -c "import sys, urllib.request; urllib.request.urlretrieve(sys.argv[1], sys.argv[2])" "${repo}/${jar_path}" "${target}"; \
      fi; \
    done

COPY requirements.txt /app/requirements.txt
RUN python3 -m pip install --no-cache-dir --progress-bar off -r /app/requirements.txt

COPY src /app/src
