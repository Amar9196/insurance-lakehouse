#!/bin/sh
# Render paper.html to PDF with headless Chrome. Paths are relative to this script.
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
"$CHROME" --headless --disable-gpu --no-pdf-header-footer \
  --print-to-pdf="$DIR/insurance-lakehouse-paper.pdf" "file://$DIR/paper.html"
