#!/usr/bin/env bash
# FinRisk-BigData-Platform | HBase 2.6.7 environment for the 1.5 GiB container.
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Standalone mode manages its own embedded ZooKeeper (no separate ZK container / host port).
export HBASE_MANAGES_ZK=true

# HMaster (standalone: hosts Master + RegionServer + embedded ZK) heap ceiling.
export HBASE_HEAPSIZE=768M
export HBASE_MASTER_OPTS="-Xms256m -Xmx768m -XX:MaxMetaspaceSize=256m"

# Auxiliary REST / Thrift daemon heaps are kept tiny so 3 JVMs fit inside 1.5 GiB.
export HBASE_REST_OPTS="-Xms32m -Xmx80m -XX:MaxMetaspaceSize=96m"
export HBASE_THRIFT_OPTS="-Xms32m -Xmx80m -XX:MaxMetaspaceSize=96m"

# No Hadoop cluster in this project: skip Hadoop classpath lookup to speed up startup.
export HBASE_DISABLE_HADOOP_CLASSPATH_LOOKUP=true

export HBASE_OPTS="${HBASE_OPTS:-} -Djava.net.preferIPv4Stack=true"