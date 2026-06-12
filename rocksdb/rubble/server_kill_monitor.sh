#!/usr/bin/env bash

if [ $# -lt 1 ]; then
    echo "server_kill_monitor.sh <pid_file>"
    exit
fi

pid_file=$1

if [ -f "${pid_file}" ]; then
  pid=$(cat "$pid_file")
  if [ -n "$pid" ] && ps -p "$pid" -o args= | grep -F "server_start_monitor.sh" >/dev/null 2>&1; then
    kill -9 "$pid" >/dev/null 2>&1 || true
    echo "Monitor has been shut down"
  else
    echo "Refusing to kill unexpected monitor pid: ${pid:-empty}"
    ps -p "$pid" -o pid,ppid,stat,args 2>/dev/null || true
  fi
  rm -f "$pid_file"
else
  echo "No monitor is running"
fi

rm -rf "${pid_file}"
