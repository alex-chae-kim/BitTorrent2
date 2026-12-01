#!/usr/bin/env bash
# Usage: ./verify_peers.sh <peer_id_a> <peer_id_b> [filename]
# Example: ./verify_peers.sh 1005 1006
# Compares length and SHA-256 hash of peer_<id>/<filename> (default: TheFile.dat).
# Exit code: 0 if both match, 1 if anything differs, 2 on usage/missing file.

if [ $# -lt 2 ]; then
  echo "Usage: $0 <peer_id_a> <peer_id_b> [filename]" >&2
  exit 2
fi

file=${3:-TheFile.dat}
a="peer_$1/$file"
b="peer_$2/$file"

for f in "$a" "$b"; do
  if [ ! -f "$f" ]; then
    echo "Missing file: $f" >&2
    exit 2
  fi
done

la=$(wc -c < "$a"); lb=$(wc -c < "$b")
ha=$(shasum -a 256 "$a" | cut -d' ' -f1)
hb=$(shasum -a 256 "$b" | cut -d' ' -f1)

status=0

if [ "$la" -eq "$lb" ]; then
  echo "Length OK   ($((la)) bytes)"
else
  echo "Length MISMATCH: $a=$((la)) bytes, $b=$((lb)) bytes"
  status=1
fi

if [ "$ha" = "$hb" ]; then
  echo "Hash OK     ($ha)"
else
  echo "Hash MISMATCH:"
  echo "  $a: $ha"
  echo "  $b: $hb"
  status=1
fi

exit $status