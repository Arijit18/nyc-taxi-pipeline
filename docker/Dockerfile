FROM apache/spark:4.0.0-python3

USER root

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

RUN apt-get update && apt-get install -y curl && \
    curl -L https://repo1.maven.org/maven2/io/delta/delta-spark_2.13/4.0.0/delta-spark_2.13-4.0.0.jar \
         -o /opt/spark/jars/delta-spark_2.13-4.0.0.jar && \
    curl -L https://repo1.maven.org/maven2/io/delta/delta-storage/4.0.0/delta-storage-4.0.0.jar \
         -o /opt/spark/jars/delta-storage-4.0.0.jar && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    jupyterlab \
    pandas \
    matplotlib \
    ipykernel \
    pyarrow \
    delta-spark==4.0.0 \
    papermill==2.6.0

WORKDIR /workspace
