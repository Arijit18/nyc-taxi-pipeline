FROM apache/spark:4.0.0-python3

USER root

RUN apt-get clean && rm -rf /var/lib/apt/lists/*

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

RUN apt-get update && apt-get install -y curl && \
    curl -s https://maven.org -o /opt/spark/jars/delta-spark_2.13-4.0.0.jar && \
    curl -s https://maven.org -o /opt/spark/jars/delta-storage-4.0.0.jar

RUN pip install --no-cache-dir \
    jupyterlab \
    pandas \
    matplotlib \
    ipykernel \
    delta-spark==4.0.0

WORKDIR /workspace
