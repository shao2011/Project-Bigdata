FROM spark:3.5.8-python3

ENV JAVA_HOME=/opt/java/openjdk
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

USER root

ENV OPENBLAS_NUM_THREADS=1 \
    OMP_NUM_THREADS=1 \
    MKL_NUM_THREADS=1 \
    NUMEXPR_NUM_THREADS=1

RUN python3 -m pip install --no-cache-dir --progress-bar off pandas==2.2.3 pyarrow==15.0.2

COPY src /app/src
