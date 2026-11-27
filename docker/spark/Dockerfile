FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir numpy==1.26.4 pandas==2.2.2
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
ENV PATH="${PATH}:/opt/spark/bin"
WORKDIR /opt/jobs
