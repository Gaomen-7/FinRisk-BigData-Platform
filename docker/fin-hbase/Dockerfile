# FinRisk-BigData-Platform | fin-hbase baked image (NO `# syntax=` line, by design)
# HBase 2.6.7 Standalone (built-in ZooKeeper, cluster.distributed=false), OpenJDK 17 JRE.
FROM python:3.10-slim-bookworm

ARG HBASE_VERSION=2.6.7
ARG HBASE_SHA512=9f8630ce74660486aea32c750b7dcd2a2f13a78a2f533bf39410285c9e30100dd6d7d9882a24da00da712a3ef27ab6a0b69d7b4cb8e9dbe9651e07dedca28dc7
ARG HBASE_MIRROR=https://mirrors.aliyun.com/apache/hbase

ENV DEBIAN_FRONTEND=noninteractive \
    TZ=Asia/Shanghai \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    HBASE_HOME=/opt/hbase \
    HBASE_CONF_DIR=/opt/hbase/conf \
    HBASE_MANAGES_ZK=true \
    HBASE_HEAPSIZE=768M \
    HBASE_LOG_DIR=/opt/hbase-data/logs \
    HBASE_PID_DIR=/opt/hbase-data/pids

ENV PATH=/usr/lib/jvm/java-17-openjdk-amd64/bin:/opt/hbase/bin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

RUN sed -i 's|http://deb.debian.org|https://mirrors.aliyun.com|g; s|https://deb.debian.org|https://mirrors.aliyun.com|g' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        ca-certificates \
        procps \
        netcat-openbsd \
        tini \
    && rm -rf /var/lib/apt/lists/* \
    && java -version 2>&1 | grep -q '17\.'

RUN set -eux; \
    curl -fL --retry 5 --retry-delay 3 --connect-timeout 30 \
        -o /tmp/hbase.tar.gz \
        "${HBASE_MIRROR}/${HBASE_VERSION}/hbase-${HBASE_VERSION}-bin.tar.gz"; \
    echo "${HBASE_SHA512}  /tmp/hbase.tar.gz" | sha512sum -c -; \
    mkdir -p /opt/hbase; \
    tar -xzf /tmp/hbase.tar.gz --strip-components=1 -C /opt/hbase; \
    rm -f /tmp/hbase.tar.gz; \
    mkdir -p /opt/hbase-data/hbase /opt/hbase-data/zookeeper /opt/hbase-data/logs /opt/hbase-data/pids; \
    rm -rf /opt/hbase/logs/* 2>/dev/null || true; \
    ls -ld /opt/hbase /opt/hbase-data

COPY docker/fin-hbase/conf/hbase-site.xml /opt/hbase/conf/hbase-site.xml
COPY docker/fin-hbase/conf/hbase-env.sh /opt/hbase/conf/hbase-env.sh
COPY docker/fin-hbase/entrypoint.sh /usr/local/bin/fin-hbase-entrypoint.sh
RUN chmod +x /usr/local/bin/fin-hbase-entrypoint.sh /opt/hbase/bin/*.sh

EXPOSE 16010 8085 9090

HEALTHCHECK --interval=15s --timeout=8s --start-period=60s --retries=12 \
  CMD curl -fsS http://127.0.0.1:8085/version/cluster | grep -q '2\.6\.7' || exit 1

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/fin-hbase-entrypoint.sh"]