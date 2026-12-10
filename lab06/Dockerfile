ARG JAVA_IMAGE=eclipse-temurin:17-jdk
ARG PYTHON_IMAGE=python:3.12-slim
ARG JAVA_PATH=/opt/java/openjdk
FROM ${JAVA_IMAGE} AS java

FROM ${PYTHON_IMAGE}
USER root
ARG JAVA_PATH
COPY --from=java ${JAVA_PATH} /opt/java
ENV JAVA_HOME=/opt/java
ENV PATH="/opt/java/bin:${PATH}"
ENV SPARK_LOCAL_IP=127.0.0.1
ENV PYSPARK_PYTHON=python
WORKDIR /work
RUN pip install --no-cache-dir pyspark==3.5.7 "pyiceberg[pyarrow,sql-sqlite,s3fs]==0.10.0"
RUN pip install --no-cache-dir boto3==1.43.117 && pip check
CMD ["python", "pipeline.py"]
