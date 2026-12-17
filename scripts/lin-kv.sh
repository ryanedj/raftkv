#!/usr/bin/env bash
# Builds the node, runs Maelstrom's lin-kv test on it, then prints the verdict, the partitions
# and the node logs. Options go to "maelstrom test", with none, the Raft chapter's single-node
# run. What follows "--" goes to each node, as "-- --read-index" for reads through a read
# index. From Git Bash, it runs itself again under WSL.
# Exit code: Maelstrom's (0 valid, 1 invalid, 2 unknown), or 3 when the run couldn't happen,
# another run being in progress included.

cd "$(dirname "$0")/.." || { echo "lin-kv.sh: can't find the repo root"; exit 3; }

case "$(uname -s)" in
  MINGW* | MSYS*)
    # MAELSTROM, if set, to WSL as is
    if [ -n "${MAELSTROM:-}" ]; then
      export MSYS2_ENV_CONV_EXCL="MAELSTROM${MSYS2_ENV_CONV_EXCL:+;$MSYS2_ENV_CONV_EXCL}"
      export WSLENV="MAELSTROM/u${WSLENV:+:$WSLENV}"
    fi
    wsl.exe --cd "$(pwd -W)" bash scripts/lin-kv.sh "$@"
    exit $?
    ;;
esac

# A non-interactive shell doesn't read the profile that puts cargo on the PATH
if ! command -v cargo > /dev/null && [ -f "$HOME/.cargo/env" ]; then
  . "$HOME/.cargo/env"
fi
# Under WSL, a target folder apart from Windows'
if grep -qi microsoft /proc/version 2> /dev/null; then
  export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$HOME/.cache/raftkv-target}"
fi
maelstrom="${MAELSTROM:-$HOME/maelstrom/maelstrom}"
work="$HOME/.cache/raftkv-maelstrom"

if ! command -v java > /dev/null; then
  echo "lin-kv.sh: no java (sudo apt install openjdk-17-jdk)"
  exit 3
fi
if [ ! -x "$maelstrom" ]; then
  echo "lin-kv.sh: no Maelstrom at $maelstrom (set MAELSTROM to its path)"
  exit 3
fi
for tool in dot gnuplot; do
  command -v "$tool" > /dev/null || echo "lin-kv.sh: warning: no $tool, so some plots will be missing"
done

echo "== Building"
if ! cargo build --quiet --locked -p node 2>&1; then
  echo "lin-kv.sh: the build failed"
  exit 3
fi
node="$(cd "${CARGO_TARGET_DIR:-target}" && pwd)/debug/node"
echo "(done)"
echo

if [ $# -eq 0 ]; then
  set -- --node-count 1 --time-limit 10 --rate 10 --concurrency 2n
fi
mkdir -p "$work"
cd "$work" || { echo "lin-kv.sh: can't enter $work"; exit 3; }
# One run at a time: two share maelstrom.out and store/latest
exec 9> lin-kv.lock
flock -n -E 3 9 || { echo "lin-kv.sh: another run is in progress in $work"; exit 3; }
# Maelstrom starts every node in /tmp and deletes nothing
rm -rf /tmp/raftkv-*
store_before="$(readlink -f store/latest 2> /dev/null)"

echo "== maelstrom test -w lin-kv --bin <node> $*"
"$maelstrom" test -w lin-kv --bin "$node" "$@" > maelstrom.out 2>&1
code=$?
echo "(exit code $code)"
echo

store="$(readlink -f store/latest 2> /dev/null)"
if [ -z "$store" ] || [ "$store" = "$store_before" ]; then
  echo "lin-kv.sh: Maelstrom made no new store directory. The end of its output:"
  tail -n 60 maelstrom.out
  [ "$code" -eq 0 ] && code=3
  exit "$code"
fi

echo "== Errors and exceptions in Maelstrom's output (first 20)"
grep -E "ERROR|Exception" maelstrom.out | head -n 20
echo

echo "== The end of Maelstrom's output: results and verdict"
tail -n 80 maelstrom.out
echo

# results.edn only counts them
echo "== Failed and unknown ops by kind and error (history.txt)"
breakdown="$(awk -F'\t' '$2 == ":fail" || $2 == ":info" { split($5, error, " "); sub(/^\[/, "", error[1]); print $2, $3, error[1] }' "$store/history.txt" | sort | uniq -c | sort -rn)"
echo "${breakdown:-(none)}"
echo

echo "== Partitions and other faults (history.txt)"
grep ":nemesis" "$store/history.txt" || echo "(none)"
echo

for log in "$store"/node-logs/*.log; do
  [ -f "$log" ] || continue
  echo "== $(basename "$log"): $(wc -l < "$log") lines"
  echo "-- other than the runtime's Received and Sent lines (first 40):"
  grep -v -E "INFO +maelstrom::runtime\] (Received|Sent) " "$log" | head -n 40
  echo "-- first 5 and last 5 lines:"
  head -n 5 "$log"
  echo "..."
  tail -n 5 "$log"
  echo
done

echo "== The whole run: $store"
if command -v wslpath > /dev/null; then
  echo "(from Windows: $(wslpath -w "$store"))"
fi
exit "$code"
