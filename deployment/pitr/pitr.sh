#!/bin/sh
set -eu
umask 077
fail() { echo "$1" >&2; exit 2; }
[ "$(id -un)" = postgres ] || fail 'Run as the postgres user'
case "${1:-}" in
  backup|watch)
    interval=${DEFNEX_PITR_INTERVAL_MINUTES:-1440}
    case "$interval" in ''|*[!0-9]*) fail 'Invalid backup interval' ;; esac
    [ "$interval" -ge 1 ] && [ "$interval" -le 10080 ] || fail 'Interval outside 1..10080'
    pgbackrest --stanza=defnex stanza-create
    while :; do
      pgbackrest --stanza=defnex check
      pgbackrest --stanza=defnex --type=full backup
      pgbackrest --stanza=defnex --output=json info
      [ "$1" = watch ] || break
      sleep "$((interval * 60))"
    done
    ;;
  recover)
    # Only a brand-new subdirectory of a separate recovery volume is permitted.
    [ "$#" = 3 ] || fail 'Expected a full backup label and UTC recovery time'
    echo "$2" | grep -Eq '^[0-9]{8}-[0-9]{6}F$' || fail 'Invalid full backup label'
    echo "$3" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?[+]00$' || fail 'Expected a UTC timestamp ending in +00'
    datadir=/recovery/pgdata
    mkdir -m 700 "$datadir" || fail 'Recovery directory already exists or is not writable'
    pgbackrest --stanza=defnex --pg1-path="$datadir" --set="$2" --type=time \
      --target="$3" --target-timeline=current --target-action=pause restore
    mkdir -m 700 /recovery/socket
    exec postgres -D "$datadir" -c listen_addresses= -c unix_socket_directories=/recovery/socket \
      -c archive_mode=off -c hot_standby=on -c default_transaction_read_only=on
    ;;
  *) fail 'Usage: defnex-pitr backup | watch | recover BACKUP_LABEL UTC_TIME' ;;
esac
