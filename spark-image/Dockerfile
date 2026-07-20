FROM bitnamilegacy/spark:3.5.1

USER root
RUN echo "spark:x:1001:1001:Spark User:/home/spark:/bin/bash" >> /etc/passwd \
    && mkdir -p /home/spark \
    && chown -R 1001:1001 /home/spark
ENV HOME=/home/spark
USER 1001

COPY jars/ /opt/bitnami/spark/jars/
COPY metrics.properties /opt/bitnami/spark/conf/
COPY spark_driver.py /app/

RUN pip install --no-cache-dir redis