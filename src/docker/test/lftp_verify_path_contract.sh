#!/bin/sh
# Run in the patched runtime image; compare the wrapper with the vendor script.
set -eu
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
verify=/usr/share/lftp/verify-file
vendor=/usr/share/lftp/verify-file.vendor
printf '%s  %s\n' b0ecd0849287011a1ebb5d84c21e540227867a6d55c957aa07210d5a18cac40d "$vendor" | sha256sum -c - >/dev/null
dir="$work/parent [literal] space"
mkdir -p "$dir"
file="$dir/payload.bin"
printf 'payload\n' > "$file"
digest=$(md5sum "$file" | cut -d ' ' -f 1)
crc=$(perl -MString::CRC32 -e 'open my $f,"<",$ARGV[0] or die $!; printf "%08X", String::CRC32::crc32($f)' "$file")
check() {
    expected=$1
    target=$2
    actual=0
    "$verify" "$dir/$target" </dev/null >/dev/null 2>&1 || actual=$?
    stock=0
    (cd "$dir" && "$vendor" "./$target" </dev/null >/dev/null 2>&1) || stock=$?
    if [ "$actual" -ne "$stock" ] || { [ "$expected" != stock ] && [ "$actual" -ne "$expected" ]; }; then
        echo "verification mismatch for $target: wrapper=$actual stock=$stock expected=$expected" >&2
        exit 1
    fi
}
printf '%s  payload.bin\n' "$digest" > "$dir/check.md5"
check 0 payload.bin
printf '%032d  payload.bin\n' 0 > "$dir/check.md5"
check 1 payload.bin
printf '%032d  payload.bin\r\n' 0 > "$dir/check.md5"
check stock payload.bin
rm "$dir/check.md5"
printf 'payload.bin %s\n' "$crc" > "$dir/check.sfv"
check 0 payload.bin
printf 'payload.bin 00000000\n' > "$dir/check.sfv"
check 1 payload.bin
printf 'payload.bin NOTCRC\n' > "$dir/check.sfv"
check stock payload.bin
printf 'payload.bin\n' > "$dir/check.sfv"
check stock payload.bin
printf 'payload.bin   \n' > "$dir/check.sfv"
check stock payload.bin
rm "$dir/check.sfv"
printf 'star payload\n' > "$dir/*text.bin"
star_digest=$(md5sum "$dir/*text.bin" | cut -d ' ' -f 1)
printf '%s  *text.bin\n' "$star_digest" > "$dir/check.md5"
check stock '*text.bin'
printf '%032d  *text.bin\n' 0 > "$dir/check.md5"
check stock '*text.bin'
rm "$dir/check.md5"
gzip -c "$file" > "$dir/archive.gz"
check 0 archive.gz
printf 'invalid gzip' > "$dir/archive.gz"
check 1 archive.gz
python3 -m zipfile -c "$dir/archive.zip" "$file"
check 0 archive.zip
printf 'invalid zip' > "$dir/archive.zip"
check 1 archive.zip
if "$verify" "$file" "$dir/archive.gz" </dev/null >/dev/null 2>&1; then
    echo 'multiple arguments did not aggregate failure' >&2; exit 1
fi
mkdir -p "$work/cwd/-" "$work/oldpwd"
printf 'payload\n' > "$work/cwd/-/payload.bin"
printf 'payload\n' > "$work/oldpwd/payload.bin"
printf '%032d  payload.bin\n' 0 > "$work/cwd/-/check.md5"
printf '%s  payload.bin\n' "$digest" > "$work/oldpwd/check.md5"
if (cd "$work/cwd" && OLDPWD="$work/oldpwd" "$verify" '-/payload.bin' </dev/null >/dev/null 2>&1); then
    echo 'relative dash parent selected OLDPWD' >&2; exit 1
fi
