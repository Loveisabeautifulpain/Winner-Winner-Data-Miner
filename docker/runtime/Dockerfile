FROM python:3.10.19-slim-bookworm@sha256:23f63358922e79a794f71be8f3723c84e5ccca9638af3f74456dc73d6184499e AS normalize
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/work HOME=/tmp
WORKDIR /work
USER 1000:1000
CMD ["python", "-B", "-m", "unittest", "discover", "-s", "pipelines/normalize"]

FROM normalize AS spark
USER root
RUN apt-get update && apt-get install -y --no-install-recommends procps bash \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /opt/requirements.txt
RUN python -m pip install --no-cache-dir --no-build-isolation -r /opt/requirements.txt
ENV JAVA_HOME=/usr/local/lib/python3.10/site-packages/jdk4py/java-runtime
ENV PATH="${JAVA_HOME}/bin:${PATH}" SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_PYTHON=/usr/local/bin/python PYSPARK_DRIVER_PYTHON=/usr/local/bin/python \
    SPARK_LOCAL_DIRS=/tmp PYSPARK_SUBMIT_ARGS="--master local[2] --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=2 --conf spark.sql.warehouse.dir=/tmp/warehouse pyspark-shell"
ARG RUNTIME_UID=1000
RUN getent passwd "${RUNTIME_UID}" >/dev/null || useradd -M -d /tmp -u "${RUNTIME_UID}" wwdm
USER 1000:1000
CMD ["python", "-B", "-m", "unittest", "discover", "-s", "pipelines/spark"]

# Test services share only the isolated container's loopback interface.
FROM apache/kafka:3.9.1@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed AS broker
FROM golang:1.22-bookworm@sha256:3d699e4d15d0f8f13c9195c0632a16702b8cbdece2955af1c23b37ae5d55a253 AS gotools
FROM spark AS streaming
COPY --from=gotools /usr/local/go /usr/local/go
ENV PATH="/usr/local/go/bin:${PATH}" GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOCACHE=/tmp/go-cache CGO_ENABLED=0
USER root
COPY --from=broker /opt/kafka /opt/kafka
ENV KAFKA_HOME=/opt/kafka KAFKA_HEAP_OPTS="-Xms128m -Xmx384m" LOG_DIR=/tmp/kafka-logs
RUN pip install --no-cache-dir kafka-python==2.2.15
ADD --checksum=sha256:d2b7068eabce2a1267103625e58efae32f7ee384db1cbc22424532ad2ed95fb4 https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.8/spark-sql-kafka-0-10_2.12-3.5.8.jar /tmp/sql-kafka.jar
ADD --checksum=sha256:85f44359b60943d262f37d1327ebb7931fe47e0392286fe3023299e25b84b0d8 https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.8/spark-token-provider-kafka-0-10_2.12-3.5.8.jar /tmp/token-provider.jar
ADD --checksum=sha256:ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83 https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /tmp/pool.jar
RUN dest="$(python -c 'import pyspark; print(pyspark.__path__[0])')/jars" && \
    cp /tmp/*.jar /opt/kafka/libs/kafka-clients-*.jar "$dest/" && chmod a+r "$dest/"*.jar
COPY offline.py /opt/offline.py
USER 1000:1000

FROM normalize AS serving
USER root
ARG RUNTIME_UID=1000
RUN getent passwd "${RUNTIME_UID}" >/dev/null || useradd -M -d /tmp -u "${RUNTIME_UID}" wwdm
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-15 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir 'psycopg[binary]==3.2.9' streamlit==1.45.1 plotly==6.1.2
COPY offline.py /opt/offline.py
USER 1000:1000

FROM streaming AS integration
USER root
RUN apt-get update && apt-get install -y --no-install-recommends postgresql-15 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir 'psycopg[binary]==3.2.9' streamlit==1.45.1 plotly==6.1.2
USER 1000:1000
