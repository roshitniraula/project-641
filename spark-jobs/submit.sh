#!/bin/bash
# Launcher for every scoring run: manual runs, the spark-scorer service and the scheduler.
#   spark-jobs/submit.sh [score_windows_spark.py args...]
#   spark-jobs/submit.sh --version
# Contract: Assignments/phase-02/CONTRACTS.md §6.
set -eo pipefail

# Compose runs this container as ${UID}:${GID}, which has no passwd entry in the image, and
# Hadoop's login then fails at SparkContext start ("invalid null input: name"). Our entrypoint
# replaces the image's /opt/entrypoint.sh, so repeat its libnss-wrapper workaround here.
attempt_setup_fake_passwd_entry() {
  local myuid; myuid="$(id -u)"
  if ! getent passwd "$myuid" &> /dev/null; then
      local wrapper
      for wrapper in {/usr,}/lib{/*,}/libnss_wrapper.so; do
        if [ -s "$wrapper" ]; then
          NSS_WRAPPER_PASSWD="$(mktemp)"
          NSS_WRAPPER_GROUP="$(mktemp)"
          export LD_PRELOAD="$wrapper" NSS_WRAPPER_PASSWD NSS_WRAPPER_GROUP
          local mygid; mygid="$(id -g)"
          # The image's version writes a literal '${SPARK_USER_NAME:-anonymous uid}' as the comment
          # field; its ':' shifts the fields, so Java's user.home becomes "-anonymous uid}" and
          # spark-submit fails ("basedir must be absolute"). Use a plain comment and HOME instead.
          printf 'spark:x:%s:%s:spark user:%s:/bin/false\n' "$myuid" "$mygid" "${HOME:-/tmp}" > "$NSS_WRAPPER_PASSWD"
          printf 'spark:x:%s:\n' "$mygid" > "$NSS_WRAPPER_GROUP"
          break
        fi
      done
  fi
}
attempt_setup_fake_passwd_entry

if [ "$#" -eq 1 ] && [ "$1" = "--version" ]; then
  exec spark-submit --version
fi

# One scoring run at a time across manual runs and the scheduler. The lock lives on the bind
# mount, so it is shared by every container (and the host). fd 9 stays open in spark-submit,
# so the lock is released when the run ends.
mkdir -p data/locks
exec 9>data/locks/scorer.lock
flock -n 9 || { echo 'skipped: another scoring run is in progress'; exit 75; }

master="${SPARK_MASTER:-local[2]}"
args=(--master "$master" --driver-memory "${SPARK_DRIVER_MEMORY:-1g}"
      --conf spark.sql.session.timeZone=UTC
      --conf spark.cassandra.connection.host=cassandra
      --conf spark.ui.showConsoleProgress=false)
case "$master" in
  yarn*)
    args+=(--deploy-mode client --num-executors 1 --executor-cores 1 --executor-memory 512m
           --conf spark.yarn.am.memory=512m
           --conf "spark.driver.host=$(hostname -i | awk '{print $1}')"
           --conf spark.driver.bindAddress=0.0.0.0)
    ;;
esac

exec spark-submit "${args[@]}" spark-jobs/score_windows_spark.py "$@"
