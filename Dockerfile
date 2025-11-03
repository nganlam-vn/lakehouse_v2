FROM apache/airflow:3.1.1-python3.10
USER root

# --- JRE 17 để chạy PySpark 3.5.x ---
ARG JRE_TAG="jdk-17.0.12+7"
ARG JRE_URL="https://github.com/adoptium/temurin17-binaries/releases/download/${JRE_TAG}/OpenJDK17U-jre_x64_linux_hotspot_17.0.12_7.tar.gz"
RUN set -eux; mkdir -p /opt/java; \
    curl -fL "$JRE_URL" -o /tmp/jre17.tgz; \
    tar -xzf /tmp/jre17.tgz -C /opt/java --strip-components=1; rm /tmp/jre17.tgz
ENV JAVA_HOME=/opt/java
ENV PATH="$JAVA_HOME/bin:$PATH"

# requirements
COPY requirements.txt /opt/airflow/requirements.txt

# --- Cài PySpark/Delta trước để tạo sẵn thư mục site-packages ---
USER airflow
ENV PATH="/home/airflow/.local/bin:$PATH"
# (khuyên dùng constraints của Airflow nếu có)
# ARG AF_CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-3.1.1/constraints-3.10.txt"
# RUN pip install --no-cache-dir -c $AF_CONSTRAINTS pyspark==3.5.1 delta-spark==3.2.0 \
RUN pip install --no-cache-dir pyspark==3.5.1 delta-spark==3.2.0 \
 && pip install --no-cache-dir -r /opt/airflow/requirements.txt

# --- Tải hadoop-aws + aws-sdk-bundle vào đúng thư mục JAR của PySpark ---
USER root
ENV PYSPARK_JARS_DIR=/home/airflow/.local/lib/python3.10/site-packages/pyspark/jars
RUN set -eux; \
    mkdir -p "$PYSPARK_JARS_DIR"; \
    curl -fL -o "$PYSPARK_JARS_DIR/hadoop-aws-3.3.4.jar" \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar; \
    curl -fL -o "$PYSPARK_JARS_DIR/aws-java-sdk-bundle-1.12.262.jar" \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

USER airflow
