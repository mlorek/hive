#!/bin/bash
# Deletes the logs of finished task attempts once a minute, so that per-row task logging
# cannot fill the log drives during a long run. A file counts as finished when it has not
# been written for two minutes. Run as root on the host:
#   sudo nohup ./reap-task-logs.sh >/dev/null 2>&1 &
while true; do
  find /mnt/disk2/hive-dae/logs /mnt/disk3/hive-dae/logs -type f -path '*/userlogs/*' -name 'syslog_attempt_*' -size +50M -mmin +2 -delete 2>/dev/null
  sleep 60
done
