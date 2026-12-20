#!/bin/sh

set -eu

if [ "$#" -ne 1 ]; then
    printf 'Usage: %s OUTPUT_PATH\n' "$0" >&2
    exit 2
fi

output_path=$1
cat > "$output_path"
byte_count=$(wc -c < "$output_path" | tr -d ' ')
printf 'Mock downstream received %s bytes\n' "$byte_count" >&2
