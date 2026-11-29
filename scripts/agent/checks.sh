#!/bin/sh
# Repository checks for an agent task run. Always exits 0 and reports JSON:
# {"passed": bool, "tail": "<last lines of output>"}; a failure goes back through the review loop.
export PATH="/opt/homebrew/bin:$PATH"
mkdir -p .cache; OUT=.cache/checks.log
run() {
  [ -z "$(gofmt -l .)" ] || { echo "gofmt needed:"; gofmt -l .; return 1; }
  go vet ./... && go test ./...
}
if run >"$OUT" 2>&1; then
  printf '{"passed": true, "tail": ""}\n'
else
  TAIL=$(tail -n 30 "$OUT" | cut -c1-240 | sed 's/\\/\\\\/g; s/"/\\"/g' | tr '\t' ' ' | awk 'BEGIN{ORS="\\n"} {print}')
  printf '{"passed": false, "tail": "%s"}\n' "$TAIL"
fi
rm -f "$OUT"
exit 0
