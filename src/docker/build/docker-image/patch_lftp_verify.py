#!/usr/bin/env python3
"""Install a literal-parent wrapper around the unchanged Debian verifier."""
import hashlib
from pathlib import Path

path = Path('/usr/share/lftp/verify-file')
source = path.read_bytes()
if hashlib.sha256(source).hexdigest() != 'b0ecd0849287011a1ebb5d84c21e540227867a6d55c957aa07210d5a18cac40d':
    raise SystemExit('unexpected lftp verify-file; review package before wrapping')
vendor = path.with_name('verify-file.vendor')
if vendor.exists():
    raise SystemExit('lftp vendor verifier destination already exists')
path.rename(vendor)
path.write_text('''#!/bin/sh
# Keep vendor verification unchanged while treating the parent path literally.
result=0
for file do
    case "$file" in
        */*) dir=${file%/*}; name=${file##*/}; [ -n "$dir" ] || dir=/ ;;
        *) dir=.; name=$file ;;
    esac
    case "$dir" in /*) ;; *) dir=./$dir ;; esac
    if ! (cd -- "$dir" && exec /usr/share/lftp/verify-file.vendor "./$name" </dev/null); then
        result=1
    fi
done
exit "$result"
''', encoding='utf-8', newline='\n')
path.chmod(0o755)
