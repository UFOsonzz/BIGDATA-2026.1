#!/bin/bash
# record-demo.sh RUN_ID [OUT_DIR]: Grafana renders of System, Global News and Quant for a running replay, one render loop per dashboard, in parallel, until the run's summary.json exists (+1 round).
# Frames feed scripts/make_demo_video.py. Run from the repo root while kubectl points at the cluster.
run=$1; db=bench_$run; out=${2:-results/demo_frames}; mkdir -p $out
q() { kubectl -n finstream exec clickhouse-0 -c clickhouse -- sh -c "clickhouse-client -u finstream --password \"\$CLICKHOUSE_PASSWORD\" -q \"$1\"" 2>/dev/null; }
done_() { kubectl -n finstream exec deploy/finstream-runner -c runner -- sh -c "test -f /app/results/suite_*/$run/summary.json" 2>/dev/null; }
loop() { # dashboard height extra
  local d=$1 i=0 last=0
  while :; do
    done_ && last=$((last+1))
    i=$((i+1)); f=$(printf '%s/%s_%04d.png' $out $d $i)
    kubectl -n finstream exec deploy/grafana -c grafana -- sh -c "curl -s -o /tmp/$d.png -w '%{http_code}' -u admin:\$GF_SECURITY_ADMIN_PASSWORD 'http://localhost:3000/render/d/$d/$d?orgId=1&width=1600&height=$2&tz=UTC&kiosk&timeout=12&var-db=$db$3'" 2>/dev/null | grep -q 200 &&
      kubectl -n finstream exec deploy/grafana -c grafana -- cat /tmp/$d.png > $f
    dt=$(q "SELECT formatDateTime(fromUnixTimestamp64Micro(max(window_end)),'%d/%m %H:%i') FROM $db.outputs WHERE metric='articles'")
    np=$(q "SELECT count() FROM $db.research FINAL WHERE kind='signal' AND JSONExtractString(payload,'status')='predicted'")
    [ -s $f ] && printf '%s\t%s\t%s\t%s\t%s\n' $(basename $f) $d "$(date +%s)" "$dt" "$np" >> $out/frames.tsv
    [ $last -ge 2 ] && break
  done
}
loop system 1000 "&from=now-15m&to=now" &
loop global 760 "&var-window=60&var-span=24" &
loop quant 1000 "&var-symbol=BTCUSDT" &
wait; echo recorded $(ls $out/*.png | wc -l) frames
