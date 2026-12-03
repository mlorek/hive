#!/bin/sh
# One-shot pre-NN bootstrap: format the NN if its data dir is empty.
# Idempotent: VERSION file presence skips the format.
#
# The HDFS-side directory setup (mkdir, tez.tar.gz upload) runs from
# the NameNode container after it's healthy, via a second one-shot
# `bootstrap` service. This avoids the start-then-stop daemon dance
# inside the init container, which can't reliably bind to 9000 while
# the NN service is racing to come up.
set -eu

NN_DIR=/var/hadoop/nn
HDFS=/opt/hadoop/bin/hdfs

if [ -f "$NN_DIR/current/VERSION" ]; then
  echo "init: NN already formatted; skipping"
  exit 0
fi

echo "init: formatting NameNode under $NN_DIR"
"$HDFS" namenode -format -nonInteractive -force -clusterId hivedae-cluster
echo "init: done"
