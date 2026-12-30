#!/usr/bin/env bash
# Usage: bash run.sh 60000 512 45
set -euo pipefail
cd -- "$(dirname -- "$0")"
if [[ $$ != 1 || ${4:-} != --isolated ]]; then
    exec unshare -Urnpf --mount-proc --kill-child bash ./run.sh "${1:-60000}" "${2:-512}" "${3:-45}" --isolated
fi
rate=$1
connections=$2
duration=$3
ip link set lo up
echo '10000 48715' > /proc/sys/net/ipv4/ip_local_port_range
ulimit -Sn 65536
sha256sum -c inputs.sha256
out=$(mktemp -d "r${rate}-c${connections}-XXXXXXXX")
echo "Logs: $out"
./q3 5005 >"$out/server.log" 2>&1 &
for i in {1..100}; do
    if [[ $(ss -Hlnt sport = :5005 | wc -l) == 16 ]]; then break; fi
    sleep 0.05
done
ss -Hlnt sport = :5005 > "$out/listeners"
[[ $(wc -l < "$out/listeners") == 16 ]]
url=http://127.0.0.2:5005/index.html
curl --noproxy '*' --max-time 3 -fsS -H 'Host: localhost:5005' "$url" > "$out/probe.html"
grep -q 'Hello HTTP' "$out/probe.html"
stats() {
    nstat -az | grep -E '^(TcpActiveOpens|TcpPassiveOpens|TcpExtTCPSynRetrans|TcpExtListenDrops|TcpExtListenOverflows) '
}
stats > "$out/before"
cmd=(./wrk2 -t8 -c"$connections" -d"${duration}s" -R"$rate" --timeout 3s -L -U
     -H 'Host: localhost:5005' -H 'Connection: keep-alive' "$url")
printf '%q ' "${cmd[@]}" > "$out/command"
"${cmd[@]}" > "$out/result.txt" 2> "$out/stderr.log"
stats > "$out/after"
awk 'NR==FNR {a[$1]=$2; next} {print $1, $2-a[$1]}' "$out/before" "$out/after" | tee "$out/tcp-delta.txt"
grep -E 'Latency Distribution| 99.000%|requests in|Requests/sec|Socket errors|Non-2xx' "$out/result.txt"
