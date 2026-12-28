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
