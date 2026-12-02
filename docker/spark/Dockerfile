# Spark image for the scorer (spark-jobs/). Python 3.8, Java 11, Spark 3.5.0.
# Built as polymarket-spark:dev by Compose; see Assignments/phase-02/CONTRACTS.md §6.
FROM apache/spark:3.5.0

USER root
# The base image's PATH doesn't include spark-submit.
ENV PATH=/opt/spark/bin:$PATH
# Lets plain `python3` import pyspark too (spark-submit sets this on its own).
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

# Driver-side Python packages: all publish Python 3.8 wheels.
RUN pip3 install --no-cache-dir \
        "numpy==1.24.4" "pandas==2.0.3" "sqlalchemy>=2.0,<2.1" "pymysql>=1.1,<1.2" "cryptography>=42,<44"

# Connectors baked in, so no --packages download at run time.
RUN curl -fL -o /opt/spark/jars/spark-cassandra-connector-assembly_2.12-3.5.0.jar \
        https://repo1.maven.org/maven2/com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.0/spark-cassandra-connector-assembly_2.12-3.5.0.jar \
 && curl -fL -o /opt/spark/jars/mysql-connector-j-8.4.0.jar \
        https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar

# Back to the image's non-root user; Compose runs it as ${UID}:${GID} anyway.
USER spark
WORKDIR /app
