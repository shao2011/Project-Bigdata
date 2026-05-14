FROM spark:3.5.8-python3

ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

USER root
WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN python3 -m pip install --no-cache-dir --progress-bar off -r /app/requirements.txt

COPY src /app/src
