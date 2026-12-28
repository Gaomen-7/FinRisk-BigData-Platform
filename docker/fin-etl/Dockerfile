# FinRisk-BigData-Platform | fin-etl one-shot baked image (NO `# syntax=` line, by design)
# Fixed toolchain: Python 3.10 + OpenJDK 17 + Apache SeaTunnel 3.1.0 (Zeta) + PySpark 3.5.3
# Runtime policy: NO apt/pip install inside the running container. Rebuild the image instead.
FROM python:3.10-slim-bookworm

ARG SEATUNNEL_VERSION=3.1.0
ARG SEATUNNEL_SHA512=ca855b7934c375146cdaec9ff0f86e030350210b1391c4fbebea10d472008046b4ca7d05bc4decd5fd2e5f8e57bcde22de79f26ad21bf2d00efbc018c5b613d8
ARG SEATUNNEL_MIRROR=https://mirrors.aliyun.com/apache/seatunnel
ARG MAVEN_MIRROR=https://maven.aliyun.com/repository/public
ARG PG_JDBC_VERSION=42.7.4
ARG MSSQL_JDBC_VERSION=12.8.1.jre11
ARG MONGODB_DRIVER_VERSION=5.2.0

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=Asia/Shanghai \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SEATUNNEL_HOME=/opt/seatunnel \
    SPARK_LOCAL_IP=127.0.0.1 \
    SPARK_LOCAL_DIRS=/tmp/spark \
    PYSPARK_PYTHON=/usr/local/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONUNBUFFERED=1

ENV PATH=/usr/lib/jvm/java-17-openjdk-amd64/bin:/opt/seatunnel/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

# 1) System packages: OpenJDK 17 JRE (headless) + download/diagnostic tools. Debian mirror -> Aliyun.
RUN sed -i 's|http://deb.debian.org|https://mirrors.aliyun.com|g; s|https://deb.debian.org|https://mirrors.aliyun.com|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        ca-certificates \
        procps \
        tini \
        netcat-openbsd \
    && rm -rf /var/lib/apt/lists/* \
    && java -version 2>&1 | grep -q '17\.'

# 2) Python deps (pinned; Huawei Cloud PyPI mirror only, long read timeout for the 317 MB pyspark sdist).
COPY docker/fin-etl/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
        --timeout 180 --retries 5 \
        -i https://repo.huaweicloud.com/repository/pypi/simple \
        -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt \
    && python -c "import pyspark, pyarrow, sqlglot, pytest, psycopg, pymongo, pymssql; assert pyspark.__version__ == '3.5.3'; print('python deps OK', pyspark.__version__)"

# 3) Apache SeaTunnel 3.1.0 binary distribution (SHA512 verified).
COPY docker/fin-etl/plugin_config /tmp/plugin_config
RUN set -eux; \
    curl -fL --retry 5 --retry-delay 3 --connect-timeout 30 \
        -o /tmp/apache-seatunnel.tar.gz \
        "${SEATUNNEL_MIRROR}/${SEATUNNEL_VERSION}/apache-seatunnel-${SEATUNNEL_VERSION}-bin.tar.gz"; \
    echo "${SEATUNNEL_SHA512}  /tmp/apache-seatunnel.tar.gz" | sha512sum -c -; \
    mkdir -p "${SEATUNNEL_HOME}"; \
    tar -xzf /tmp/apache-seatunnel.tar.gz --strip-components=1 -C "${SEATUNNEL_HOME}"; \
    rm -f /tmp/apache-seatunnel.tar.gz; \
    cp /tmp/plugin_config "${SEATUNNEL_HOME}/config/plugin_config"; \
    rm -f /tmp/plugin_config; \
    cd "${SEATUNNEL_HOME}"; \
    SEATUNNEL_MAVEN_REPOSITORY="${MAVEN_MIRROR}" bash bin/install-plugin.sh "${SEATUNNEL_VERSION}"; \
    ls -lh "${SEATUNNEL_HOME}/connectors"

# 4) JDBC drivers + MongoDB sync driver into SeaTunnel lib (baked, no runtime downloads).
RUN set -eux; \
    curl -fL --retry 5 -o "${SEATUNNEL_HOME}/lib/postgresql-${PG_JDBC_VERSION}.jar" \
        "${MAVEN_MIRROR}/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"; \
    curl -fL --retry 5 -o "${SEATUNNEL_HOME}/lib/mssql-jdbc-${MSSQL_JDBC_VERSION}.jar" \
        "${MAVEN_MIRROR}/com/microsoft/sqlserver/mssql-jdbc/${MSSQL_JDBC_VERSION}/mssql-jdbc-${MSSQL_JDBC_VERSION}.jar"; \
    curl -fL --retry 5 -o "${SEATUNNEL_HOME}/lib/mongodb-driver-sync-${MONGODB_DRIVER_VERSION}.jar" \
        "${MAVEN_MIRROR}/org/mongodb/mongodb-driver-sync/${MONGODB_DRIVER_VERSION}/mongodb-driver-sync-${MONGODB_DRIVER_VERSION}.jar"; \
    curl -fL --retry 5 -o "${SEATUNNEL_HOME}/lib/mongodb-driver-core-${MONGODB_DRIVER_VERSION}.jar" \
        "${MAVEN_MIRROR}/org/mongodb/mongodb-driver-core/${MONGODB_DRIVER_VERSION}/mongodb-driver-core-${MONGODB_DRIVER_VERSION}.jar"; \
    curl -fL --retry 5 -o "${SEATUNNEL_HOME}/lib/bson-${MONGODB_DRIVER_VERSION}.jar" \
        "${MAVEN_MIRROR}/org/mongodb/bson/${MONGODB_DRIVER_VERSION}/bson-${MONGODB_DRIVER_VERSION}.jar"

# 5) Bound SeaTunnel Zeta JVM heap for the 3.5g container (SeaTunnel and PySpark run serially).
RUN set -eux; \
    sed -i 's/^# -Xms2g/-Xms512m/; s/^# -Xmx2g/-Xmx1024m/; s/^-XX:MaxMetaspaceSize=2g/-XX:MaxMetaspaceSize=512m/' "${SEATUNNEL_HOME}/config/jvm_options"; \
    grep -E 'Xm[sx]|MaxMetaspaceSize' "${SEATUNNEL_HOME}/config/jvm_options"

# 6) Sanity check at build time.
RUN mkdir -p /tmp/spark /tmp/build-smoke && cd /tmp/build-smoke \
    && python -c "import pyspark; s=pyspark.sql.SparkSession.builder.master('local[1]').appName('build-smoke').config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','2').getOrCreate(); assert s.range(5).count()==5; s.stop(); print('pyspark build smoke OK')" \
    && rm -rf /tmp/build-smoke /tmp/spark/*

WORKDIR /workspace
RUN mkdir -p /workspace /warehouse_hdfs /logs /tmp/spark

HEALTHCHECK --interval=60s --timeout=25s --start-period=20s --retries=5 \
  CMD bash -lc "java -version 2>&1 | grep -q '17\.' && python -c 'import pyspark, pyarrow, sqlglot'"

CMD ["sleep", "infinity"]