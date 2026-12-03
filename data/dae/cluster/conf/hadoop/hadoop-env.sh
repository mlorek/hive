# JDK 21 reflection allowances. Re-exported as YARN_OPTS so the AM
# and task containers inherit them too.
export JAVA_HOME=/opt/java/openjdk
export HADOOP_LOG_DIR=${HADOOP_LOG_DIR:-/var/hadoop/logs}
export HADOOP_OPTS="${HADOOP_OPTS:-} \
  --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens java.base/java.io=ALL-UNNAMED \
  --add-opens java.base/java.net=ALL-UNNAMED \
  --add-opens java.base/java.nio=ALL-UNNAMED \
  --add-opens java.base/java.util=ALL-UNNAMED \
  --add-opens java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens java.security.jgss/sun.security.krb5=ALL-UNNAMED"
export YARN_OPTS="${YARN_OPTS:-} ${HADOOP_OPTS}"
