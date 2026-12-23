#!/usr/bin/env bash
# Samples what the host saw while a `mie ingest` captured (ADR-069): the
# process's TCP sockets and threads, the host's load, pressure and dropped
# packets, the uplink's state and two pings. `mie capture-lag --evidence`
# joins the file with the raw store and classifies the delivery stalls.
#
#   tools/capture-evidence.sh --pid <pid> --out <file> [--near <host>] [--far <host>]
#
# Start one per `mie ingest` process, as the same user, with a new file. It
# ends, with its pings, when the process ends. --near is a target close to
# the uplink (default: a public anycast resolver), --far one in the cloud
# region of the exchange's edge (default: a public reachability test address
# of the cloud provider, Tokyo): the exchange's stream host answers no ICMP.
#
# The file names the uplink's type only: no interface, network, address or
# host name.
#
# First line `#mie-evidence 1`, then tab-separated lines
# `<UTC ms> <kind> <fields>`; `-` is a value that could not be read. Once a
# second, all lines of one tick with the same time and `sys` last:
#
#   sock   local port, Recv-Q, rcv_ooopack, data_segs_in, bytes_received,
#          lastrcv (ms), smoothed RTT (us)
#          one per established TCP socket of the process
#   thr    name, run-queue delay (ns), CPU time (ns), one per thread
#   sys    uptime (ms, suspend included), load1, CPU, IO and memory pressure
#          (`some avg10`), TCP drops (TCPBacklogDrop + TCPRcvQDrop +
#          RcvPruned), softnet drops, uplink number (grows when the uplink
#          becomes another interface), uplink up (1, 0), uplink drops
#          (rx_dropped + rx_missed_errors), uplink received bytes, uplink
#          sent bytes, and the number of `sock` lines of this tick
#
# and besides:
#
#   link   uplink number, type (wifi, mobile, ethernet, other, none), up
#          on change and once a minute
#   probe  near|far, `start` or `end` of a ping process, or ICMP sequence
#          number and RTT (us) of a reply, at the time of the reply
#
# Exits 0 when the process ended (or on SIGINT/SIGTERM), 1 when the file
# cannot be written, 2 on a usage error, an existing output file, a process
# that is gone or not the caller's, or a missing or too old tool.
set -uo pipefail
# A decimal point in $EPOCHREALTIME and in the output of ping.
export LC_ALL=C

die() {
  echo "capture-evidence: $1" >&2
  exit 2
}

usage() {
  echo "usage: tools/capture-evidence.sh --pid <pid> --out <file> [--near <host>] [--far <host>]" >&2
  exit 2
}

pid=
out=
near=1.1.1.1
far=13.112.63.251
while [[ $# -gt 0 ]]; do
  [[ $# -ge 2 && -n $2 && $2 != -* ]] || usage
  case $1 in
    --pid) pid=$2 ;;
    --out) out=$2 ;;
    --near) near=$2 ;;
    --far) far=$2 ;;
    *) usage ;;
  esac
  shift 2
done
[[ $pid =~ ^[1-9][0-9]*$ && -n $out ]] || usage

for tool in ss ping ip getent grep; do
  type -P "$tool" >/dev/null || die "missing tool: $tool"
done
# A counter `ss` leaves out reads as zero, so both must know it: without it
# every stall would look free of loss. Kernel: `tcpi_rcv_ooopack`, Linux 5.4.
grep -qa rcv_ooopack "$(type -P ss)" || die "ss is too old: it does not know rcv_ooopack"
IFS=.- read -r major minor _ </proc/sys/kernel/osrelease
((major > 5 || (major == 5 && minor >= 4))) || die "the kernel is older than 5.4: no rcv_ooopack"

# Prints the start time of the process; fails once it is gone or a zombie.
started() {
  local stat fields
  { read -r stat <"/proc/$pid/stat"; } 2>/dev/null || return 1
  # The name in parentheses may hold anything, spaces and `)` too.
  read -ra fields <<<"${stat##*) }"
  [[ ${fields[0]} != [ZX] ]] || return 1
  started_at=${fields[19]}
}
started || die "no process $pid"
process_start=$started_at
[[ -O /proc/$pid || $EUID -eq 0 ]] || die "process $pid belongs to another user"

resolve() {
  local address
  read -r address _ < <(getent ahosts "$1") || die "cannot resolve the $2 host"
  echo "$address"
}
near=$(resolve "$near" near) || exit 2
far=$(resolve "$far" far) || exit 2

(set -o noclobber && : >"$out") 2>/dev/null || die "cannot create $out, or it exists"
exec {log}>>"$out" || die "cannot write $out"

# One `printf`, one write: a killed script tears the last line at most.
emit() {
  local IFS=$'\t'
  printf '%s\n' "$*" >&"$log" || {
    echo "capture-evidence: cannot write the evidence file" >&2
    exit 1
  }
}

# Sets `at` (UTC ms) and `uptime` (ms), read within 20 ms of each other.
clock() {
  local before after
  for _ in 1 2 3 4 5; do
    read -r before _ </proc/uptime
    at=$((${EPOCHREALTIME/./} / 1000))
    read -r after _ </proc/uptime
    before=$((10#${before/./}))
    after=$((10#${after/./}))
    if ((after - before <= 1)); then
      uptime=$((before * 10))
      return
    fi
  done
  uptime=-
}

targets=(near far)
addresses=("$near" "$far")
ping_pid=('' '')
ping_fd=('' '')

probe_start() {
  local fd
  exec {fd}< <(exec ping -D -n -i 0.2 "${addresses[$1]}" 2>/dev/null {log}>&-)
  ping_pid[$1]=$!
  ping_fd[$1]=$fd
  emit $((${EPOCHREALTIME/./} / 1000)) probe "${targets[$1]}" start
}

probe_stop() {
  local fd=${ping_fd[$1]}
  [[ -n $fd ]] || return 0
  kill "${ping_pid[$1]}" 2>/dev/null
  wait "${ping_pid[$1]}" 2>/dev/null
  exec {fd}<&-
  ping_fd[$1]=
  emit $((${EPOCHREALTIME/./} / 1000)) probe "${targets[$1]}" end
}

reply='^\[([0-9]+)\.([0-9]{3})[0-9]*\] [0-9]+ bytes from .*icmp_seq=([0-9]+) .*time=([0-9]+)(\.([0-9]+))? ms'

# Writes the replies that arrived since the last tick. A ping that ended
# (it cannot start without a route) starts again at the next tick.
probe_drain() {
  local line us
  if [[ -z ${ping_fd[$1]} ]]; then
    probe_start "$1"
    return
  fi
  while read -t 0 -u "${ping_fd[$1]}"; do
    if ! read -r -t 1 -u "${ping_fd[$1]}" line; then
      probe_stop "$1"
      return
    fi
    if [[ $line =~ $reply && $line != *DUP!* ]]; then
      us=${BASH_REMATCH[6]}000
      us=$((BASH_REMATCH[4] * 1000 + 10#${us:0:3}))
      emit "${BASH_REMATCH[1]}${BASH_REMATCH[2]}" probe "${targets[$1]}" "${BASH_REMATCH[3]}" "$us"
    fi
  done
}

# Prints the TCP_INFO field $2 of the socket line $1. `ss` leaves a zero
# out, and every established socket has received a segment: with `segs_in`
# in the line a missing field is 0, without it nothing was read.
field() {
  if [[ $1 =~ [[:space:]]$2:([0-9]+) ]]; then
    value=${BASH_REMATCH[1]}
  elif [[ $1 == *" segs_in:"* ]]; then
    value=0
  else
    value=-
  fi
}

# One `sock` line per socket of the process; sets `socks` to their number.
sockets() {
  local all recvq address info line name value us
  socks=-
  all=$(ss -tinpHO state established 2>/dev/null) || return
  socks=0
  while read -r recvq _ address _ info; do
    [[ $info == *"pid=$pid,"* ]] || continue
    info=" $info"
    line=("${address##*:}" "$recvq")
    for name in rcv_ooopack data_segs_in bytes_received lastrcv; do
      field "$info" "$name"
      line+=("$value")
    done
    us=-
    if [[ $info =~ [[:space:]]rtt:([0-9]+)(\.([0-9]+))? ]]; then
      us=${BASH_REMATCH[3]}000
      us=$((BASH_REMATCH[1] * 1000 + 10#${us:0:3}))
    fi
    emit "$at" sock "${line[@]}" "$us"
    socks=$((socks + 1))
  done <<<"$all"
}

threads() {
  local task name cpu delay
  for task in "/proc/$pid/task/"*; do
    { read -r name <"$task/comm" && read -r cpu delay _ <"$task/schedstat"; } 2>/dev/null || continue
    emit "$at" thr "${name//$'\t'/ }" "$delay" "$cpu"
  done
}

# Sets `value` to `some avg10` of a pressure file.
pressure() {
  value=-
  [[ -r /proc/pressure/$1 ]] || return 0
  read -r _ value _ </proc/pressure/"$1" 2>/dev/null
  value=${value#avg10=}
}

tcp_drops() {
  local tag names values i
  drops=-
  while read -r tag names; do
    [[ $tag == TcpExt: ]] || continue
    read -r _ values
    read -ra names <<<"$names"
    read -ra values <<<"$values"
    local found=0 sum=0
    for i in "${!names[@]}"; do
      case ${names[i]} in
        TCPBacklogDrop | TCPRcvQDrop | RcvPruned)
          sum=$((sum + values[i]))
          found=$((found + 1))
          ;;
      esac
    done
    ((found == 3)) && drops=$sum
    return
  done </proc/net/netstat
}

softnet_drops() {
  local dropped
  softnet=0
  while read -r _ dropped _; do
    softnet=$((softnet + 16#$dropped))
  done </proc/net/softnet_stat
}

link_number=0
link_device=
link_shown=

# The interface that carries the near target. Its name stays in here.
uplink() {
  local route device state line dropped missed dir
  link_type=none link_up=- link_drops=- link_bytes=- link_sent=-
  if route=$(ip -o route get "$near" 2>&1); then
    [[ $route =~ [[:space:]]dev[[:space:]]+([^[:space:]]+) ]] || return
    device=${BASH_REMATCH[1]}
    dir=/sys/class/net/$device
    if [[ $device != "$link_device" ]]; then
      link_device=$device
      link_number=$((link_number + 1))
    fi
    link_type=other
    if [[ -e $dir/device ]] && read -r line <"$dir/type" && [[ $line == 1 ]]; then
      link_type=ethernet
    fi
    while read -r line; do
      case $line in
        DEVTYPE=wlan) link_type=wifi ;;
        DEVTYPE=wwan) link_type=mobile ;;
        DEVTYPE=*) link_type=other ;;
      esac
    done <"$dir/uevent"
    {
      read -r state <"$dir/operstate" &&
        read -r dropped <"$dir/statistics/rx_dropped" &&
        read -r missed <"$dir/statistics/rx_missed_errors" &&
        read -r link_bytes <"$dir/statistics/rx_bytes"
    } || return
    link_drops=$((dropped + missed))
    # Only printed, so a tick is complete without it.
    read -r link_sent <"$dir/statistics/tx_bytes" || link_sent=-
    # A mobile or a tunnel interface reports no state of its own.
    if [[ $state == up || $state == unknown ]]; then link_up=1; else link_up=0; fi
  elif [[ $route == *unreachable* || $route == *"No route"* ]]; then
    link_up=0
  fi
} 2>/dev/null

system() {
  local load cpu io memory state
  read -r load _ </proc/loadavg
  pressure cpu && cpu=$value
  pressure io && io=$value
  pressure memory && memory=$value
  tcp_drops
  softnet_drops
  state="$link_number"$'\t'"$link_type"$'\t'"$link_up"$'\t'$((at / 60000))
  if [[ $state != "$link_shown" ]]; then
    link_shown=$state
    emit "$at" link "$link_number" "$link_type" "$link_up"
  fi
  emit "$at" sys "$uptime" "$load" "$cpu" "$io" "$memory" "$drops" "$softnet" \
    "$link_number" "$link_up" "$link_drops" "$link_bytes" \
    "$link_sent" "$socks"
}

# A descriptor nothing ever arrives on: `read -t` on it sleeps without a
# process.
exec {idle}<> <(:)

# Sleeps until 20 ms into the next second, so that a tick never lands in
# the second before its own.
next_second() {
  local now left
  now=${EPOCHREALTIME/./}
  left=$((1020000 - now % 1000000))
  printf -v left '%d.%06d' $((left / 1000000)) $((left % 1000000))
  read -r -t "$left" -u "$idle"
}

# shellcheck disable=SC2329 # invoked by the trap
finish() {
  trap - EXIT
  probe_stop 0
  probe_stop 1
}
trap finish EXIT
trap 'exit 0' INT TERM

printf '#mie-evidence 1\n' >&"$log" || exit 1
probe_start 0
probe_start 1
while started && [[ $started_at == "$process_start" ]]; do
  clock
  sockets
  threads
  probe_drain 0
  probe_drain 1
  uplink
  system
  next_second
done
exit 0
