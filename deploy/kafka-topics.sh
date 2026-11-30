#!/bin/sh
# Створює теми "назва:партиції" зі змінної TOPICS (один раз, сервіс kafka-init). Наявні теми зберігаються.
# Скрипт — з каркаса курсу DPC (configs/kafka/topics.sh).
set -eu

BIN=/opt/kafka/bin
for t in $TOPICS; do
  "$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "${t%%:*}" --partitions "${t##*:}" --replication-factor 1
done
"$BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
