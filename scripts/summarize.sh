#!/bin/sh
# Median of tunnel bytes, hit rate and elapsed across runs for each scenario/mode.
cd "$(dirname "$0")/../bench-results" || exit 1
for s in repeat_identical unique_random partial_change; do
  for m in raw fcn; do
    grep -h "^ *$m " $s.run*.txt | awk -v s=$s -v m=$m '
      { w[NR]=$2; r[NR]=$3; e[NR]=$9; n=NR }
      END {
        # simple median for n=3 (sorted by insertion via bubble)
        for(i=1;i<=n;i++)for(j=i+1;j<=n;j++){ if(w[j]<w[i]){t=w[i];w[i]=w[j];w[j]=t} }
        printf "%-16s %-4s tunnel_bytes_median=%s (min=%s max=%s) runs=%d\n", s, m, w[int((n+1)/2)], w[1], w[n], n
      }'
  done
done
