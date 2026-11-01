#!/usr/bin/env bash
# Run inside a disposable local SeedSync image with the candidate at /candidate.
set -euo pipefail

mkdir -p /config /downloads /mounts /staging /tmp/ownership-test/bin
retain_logs() {
    cp /tmp/ownership-test/*.log /evidence/ 2>/dev/null || true
}
trap retain_logs EXIT
chmod 777 /tmp/ownership-test
cat > /tmp/ownership-test/bin/chown <<'EOF'
#!/bin/bash
printf '%s\n' "$*" >> /tmp/ownership-test/chown.log
exec /usr/bin/chown "$@"
EOF
cat > /tmp/ownership-test/bin/stat <<'EOF'
#!/bin/bash
if [ -e /tmp/ownership-test/fail-stat ] && [ "${*: -1}" = /staging ]; then
    exit 1
fi
exec /usr/bin/stat "$@"
EOF
chmod 755 /tmp/ownership-test/bin/{chown,stat}
export PATH="/tmp/ownership-test/bin:$PATH"
touch /tmp/ownership-test/chown.log
chmod 666 /tmp/ownership-test/chown.log

ctime_ns() { python3 -c 'import os,sys; print(os.stat(sys.argv[1]).st_ctime_ns)' "$1"; }
assert_no_chown() { ! grep -Eq "(^| )$1$" /tmp/ownership-test/chown.log; }
assert_chown() { grep -Eq "(^| )$1$" /tmp/ownership-test/chown.log; }

# Matching downloads must not be touched; mismatch mounts must be repaired
# without traversing its child. A failed stat on staging must call chown.
/usr/bin/chown 1000:1000 /config /downloads /staging
/usr/bin/chown 0:0 /mounts
chmod 700 /config
touch /downloads/sentinel /mounts/sentinel /staging/sentinel
/usr/bin/chown 0:0 /downloads/sentinel /mounts/sentinel /staging/sentinel
before="$(ctime_ns /downloads)"
touch /tmp/ownership-test/fail-stat
PUID=1000 PGID=1000 /candidate /bin/true > /tmp/ownership-test/root.log 2>&1
after="$(ctime_ns /downloads)"
test "$before" = "$after"
assert_no_chown /downloads
assert_chown /mounts
assert_chown /staging
grep -Eq '^-R .* /home/[^ ]*/\.ssh$' /tmp/ownership-test/chown.log
grep -Eq '^-R .* /home/[^ ]*/tmp$' /tmp/ownership-test/chown.log
test "$(/usr/bin/stat -c %u:%g /mounts)" = 1000:1000
for root in /downloads /mounts /staging; do
    test "$(/usr/bin/stat -c %u:%g "$root/sentinel")" = 0:0
done
printf 'root: matching ctime_ns=%s; mismatch repaired; descendant unchanged; stat failure fell back\n' "$after"
cp /tmp/ownership-test/chown.log /evidence/root-chown.log

# Legacy nonroot: already-owned mount stays unchanged; writable mismatched
# downloads triggers the existing best-effort failed chown path.
rm /tmp/ownership-test/fail-stat
/usr/bin/chown -R 1101:1102 /config
/usr/bin/chown 0:0 /downloads
chmod 777 /downloads /staging
/usr/bin/chown 1101:1102 /mounts /staging
: > /tmp/ownership-test/chown.log
before="$(ctime_ns /mounts)"
setpriv --reuid=1101 --regid=1102 --clear-groups /candidate /bin/true > /tmp/ownership-test/nonroot.log 2>&1
after="$(ctime_ns /mounts)"
test "$before" = "$after"
assert_no_chown /mounts
assert_chown /downloads
test "$(/usr/bin/stat -c %u:%g /downloads)" = 0:0
grep -Fq 'Skipping ownership update for downloads directory' /tmp/ownership-test/nonroot.log
printf 'nonroot: matching ctime_ns=%s; mismatch retained with best-effort failure\n' "$after"
