#!/bin/bash
# Self-test of check-disk.sh, safe-test.sh, clean-tmp.sh and the benchmark's
# disk guard. Builds nothing and writes only a few KB under .tmp/; low disk
# is simulated with FCN_FAKE_FREE_FILE (which can only lower the reading).
#
# usage: scripts/test-safety.sh
set -u
cd "$(dirname "$0")/.."
. scripts/lib/disk.sh

pass=0
fail=0
ok() { pass=$((pass + 1)); echo "ok   $*"; }
bad() { fail=$((fail + 1)); echo "FAIL $*"; }
expect() { # expect <want-status> <got-status> <description>
	if [ "$1" = "$2" ]; then ok "$3 (status $2)"; else bad "$3: want status $1, got $2"; fi
}

mkdir -p .tmp
work=$(mktemp -d "$FCN_ROOT/.tmp/selftest.XXXXXX")
fake="$work/free"
gib() { gib_to_kib "$1" >"$fake"; }
export FCN_FAKE_FREE_FILE="$fake"
# Unrelated process that must survive every test.
sleep 600 &
bystander=$!
cleanup() {
	kill "$bystander" 2>/dev/null; wait "$bystander" 2>/dev/null
	case "$work" in "$FCN_ROOT"/.tmp/selftest.??????) rm -rf "$work" ;; esac
}
trap cleanup EXIT

# ---- check-disk tiers ----
for case in "1.5 full 4" "2.5 edit 0" "1.9 edit 4" "2.5 verify 3" "4 verify 0" "4 light 3" "6 light 0" "6 full 3" "9.9 mc 3" "12 full 0" "12 mc 0"; do
	set -- $case
	gib "$1"
	scripts/check-disk.sh --class "$2" --quiet 2>/dev/null
	expect "$3" $? "check-disk at $1 GiB, class $2"
done
gib 2.5
t=$(scripts/check-disk.sh | awk '/^tier:/ {print $2}')
[ "$t" = "edit:" ] && ok "2.5 GiB is tier edit" || bad "2.5 GiB tier: $t"

# ---- the fake reading cannot raise free space ----
echo 999999999999 >"$fake"
real=$(FCN_FAKE_FREE_FILE= min_free_kib "$FCN_ROOT")
got=$(min_free_kib "$FCN_ROOT")
[ "$got" = "$real" ] && ok "fake value above real free space is ignored" || bad "fake raised free space: $got vs $real"

# ---- normal run: status, TMPDIR, cleanup ----
gib 50
out=$(scripts/safe-test.sh --class full -- sh -c 'echo "$TMPDIR" > "$0"; touch "$TMPDIR/x"; exit 7' "$work/tmpdir" 2>"$work/log")
expect 7 $? "command status is passed through"
td=$(cat "$work/tmpdir")
case "$td" in "$FCN_ROOT"/.tmp/safe-run.??????/tmp) ok "TMPDIR is inside the run directory" ;; *) bad "TMPDIR=$td" ;; esac
[ ! -e "$(dirname "$td")" ] && ok "run directory removed afterwards" || bad "run directory left: $td"

# ---- refused at start ----
gib 4
scripts/safe-test.sh --class full -- true 2>/dev/null
expect 3 $? "full refused at 4 GiB"
gib 1
scripts/safe-test.sh --class edit -- true 2>/dev/null
expect 4 $? "everything refused below 2 GiB"
n=$(ls -d .tmp/safe-run.* 2>/dev/null | wc -l | tr -d ' ')
[ "$n" = 0 ] && ok "no run directory created when refused" || bad "$n run directories after refusals"

# ---- stop when free space drops during the run ----
gib 50
scripts/safe-test.sh --class full --interval 1 -- sh -c 'sleep 300 & sleep 300; wait' 2>"$work/log" &
w=$!
sleep 2
gib 6 # below the 10 GiB that full needs
wait "$w"
expect 75 $? "full run stopped when free space fell below 10 GiB"
sleep 1
left=$(ps -axo command= | grep -c '[s]leep 300')
[ "$left" = 0 ] && ok "all processes of the stopped run are gone" || bad "$left 'sleep 300' still running"
kill -0 "$bystander" 2>/dev/null && ok "unrelated process untouched" || bad "unrelated process was killed"
grep -q 'STOPPING: free space fell to 6.00 GiB' "$work/log" && ok "stop reason logged" || bad "no stop reason in log"
n=$(ls -d .tmp/safe-run.* 2>/dev/null | wc -l | tr -d ' ')
[ "$n" = 0 ] && ok "run directory removed after a stop" || bad "$n run directories after stop"

# ---- light run continues at 6 GiB, stops below 2 GiB with status 76 ----
gib 6
scripts/safe-test.sh --class light --interval 1 -- sleep 300 2>"$work/log" &
w=$!
sleep 3
kill -0 "$w" 2>/dev/null && ok "light run keeps running at 6 GiB" || bad "light run stopped at 6 GiB"
gib 1.5
wait "$w"
expect 76 $? "run stopped below 2 GiB with the report-to-user status"
grep -q 'report to the user' "$work/log" && ok "stop-level message logged" || bad "no stop-level message"

# ---- temp directory size limit ----
gib 50
scripts/safe-test.sh --interval 1 --max-tmp 0.001 -- sh -c 'dd if=/dev/zero of="$TMPDIR/big" bs=1024 count=3072 2>/dev/null; sleep 60' 2>"$work/log"
expect 75 $? "stopped when the run's temp directory passed its limit"

# ---- a command ignoring SIGTERM gets SIGKILL ----
scripts/safe-test.sh --interval 1 -- sh -c 'trap "" TERM; sleep 300 & wait; sleep 300' 2>"$work/log" &
w=$!
sleep 2
gib 6
wait "$w"
expect 75 $? "TERM-ignoring command stopped"
grep -q 'SIGKILL' "$work/log" && ok "SIGKILL sent after 10 s" || bad "no SIGKILL logged"
sleep 1
[ "$(ps -axo command= | grep -c '[s]leep 300')" = 0 ] && ok "nothing left running" || bad "processes left"

# ---- interrupting the wrapper stops its command ----
gib 50
scripts/safe-test.sh --interval 1 -- sleep 300 2>"$work/log" &
w=$!
sleep 2
kill -TERM "$w"
wait "$w"
expect 130 $? "interrupted wrapper"
sleep 1
[ "$(ps -axo command= | grep -c '[s]leep 300')" = 0 ] && ok "command stopped with the wrapper" || bad "command survived the wrapper"

# ---- clean-tmp removes only stale, marked run directories ----
stale="$FCN_ROOT/.tmp/safe-run.STALE1"
mkdir -p "$stale/tmp" && echo "fcn-safe-run pid=999999 start=1" >"$stale/.fcn-safe-run"
nomark="$FCN_ROOT/.tmp/safe-run.NOMARK"
mkdir -p "$nomark"
other="$FCN_ROOT/.tmp/keep-me"
mkdir -p "$other"
ln -s "$work" "$FCN_ROOT/.tmp/safe-run.LINK01"
echo "fcn-safe-run pid=999999 start=1" >"$work/.fcn-safe-run"
scripts/clean-tmp.sh --delete >"$work/log" 2>&1
[ ! -e "$stale" ] && ok "stale marked run directory removed" || bad "stale run directory kept"
[ -d "$nomark" ] && ok "directory without marker kept" || bad "unmarked directory removed"
[ -d "$other" ] && ok "unrelated directory kept" || bad "unrelated directory removed"
[ -d "$work" ] && [ -L "$FCN_ROOT/.tmp/safe-run.LINK01" ] && ok "symlink and its target kept" || bad "symlink or target removed"
rm -f "$FCN_ROOT/.tmp/safe-run.LINK01" "$work/.fcn-safe-run"
rmdir "$nomark" "$other"

# ---- benchmark guard ----
if command -v node >/dev/null 2>&1; then
	gib 9
	node -e "import('./testbed/bench/diskguard.mjs').then(d => { try { d.checkStart('.'); process.exit(1) } catch (e) { process.exit(0) } })"
	expect 0 $? "benchmark refuses to start at 9 GiB"
	gib 50
	node -e "import('./testbed/bench/diskguard.mjs').then(d => { d.checkStart('.'); const fs = require('fs'); setTimeout(() => fs.writeFileSync(process.env.FCN_FAKE_FREE_FILE, String(8 * 2 ** 20)), 300); d.watch('.', (m) => { console.log(m); process.exit(0) }, 100); setTimeout(() => process.exit(1), 5000) })" >"$work/log"
	expect 0 $? "benchmark guard fires when free space falls below 10 GiB"
fi

echo
echo "$pass passed, $fail failed"
[ "$fail" -eq 0 ]
