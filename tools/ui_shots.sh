#!/bin/bash
# ui_shots.sh <outdir> <base url> <view: everyday|engineer> <name>=<path> ...
# Each page at 1440 px and at 390 px, the same headless-Chrome method as U1/P1 (no install):
# headless Chrome lays nothing out narrower than 500 px, so the phone width is a 390 px frame, cropped.
# The view is set the way a person sets it (the Everyday | Engineer switch), in a profile of its own.
out=$1; base=$2; view=$3; shift 3
CH="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
prof=$(mktemp -d); mkdir -p "$out"
run(){ "$CH" --headless=new --disable-gpu --hide-scrollbars --user-data-dir="$prof" --virtual-time-budget=${WAIT:-5000} "$@" >/dev/null 2>&1; }
run --dump-dom "$base/view?mode=$view&back=/" >/dev/null
for pair in "$@"; do
  name=${pair%%=*}; path=${pair#*=}
  run --window-size=1440,${H:-1800} --screenshot="$out/$name-1440.png" "$base$path"
  frame="$prof/frame.html"
  echo "<!doctype html><body style='margin:0;background:#fff;display:flex;justify-content:center'><iframe src='$base$path' style='border:0;width:390px;height:${HP:-3000}px;display:block'></iframe>" > "$frame"
  run --window-size=600,${HP:-3000} --screenshot="$out/$name-390.png" "file://$frame"
  sips --cropToHeightWidth ${HP:-3000} 390 "$out/$name-390.png" >/dev/null 2>&1
done
rm -rf "$prof"
