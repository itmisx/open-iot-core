#!/usr/bin/env bash
# 汇总 CI 上分到几台机器跑的用例（TST-407）。
#
#   scripts/merge-shards.sh <server|cluster> <coverprofile>
#
# 读 <coverprofile>.<份>、.all（完整清单）与 .ok（这一份通过的用例），核对之后并成
# <coverprofile>。每台机器只知道自己那一份全过了，少分了一份、两台算出的清单不同，
# 它们都看不出来，所以完整性只能在这里判：合起来必须恰好等于完整清单，不多不少。
set -euo pipefail

pkg=$1
out=$2
fail() { echo "$pkg: $*" >&2; exit 1; }

shopt -s nullglob
alls=("$out".*.all)
[ "${#alls[@]}" -gt 0 ] || fail "没有找到任何一份结果（$out.*.all）"
want=${alls[0]}
[ -s "$want" ] || fail "完整清单是空的：$want"
profiles=()
oks=()
for all in "${alls[@]}"; do
	cmp -s "$want" "$all" || fail "$want 与 $all 的完整清单不同，各台机器跑的不是同一份代码"
	base=${all%.all}
	[ -s "$base" ] && [ -f "$base.ok" ] || fail "$base 的结果不全"
	profiles+=("$base")
	oks+=("$base.ok")
done
if ! gap=$(diff "$want" <(sort "${oks[@]}")); then
	echo "$gap" | sed -n 's/^< /漏跑: /p; s/^> /重复或多余: /p' >&2
	fail "各份合起来与完整清单不符"
fi

{
	head -1 "${profiles[0]}"
	for p in "${profiles[@]}"; do tail -n +2 "$p"; done
} >"$out"
echo "$pkg: ${#profiles[@]} 份合计 $(wc -l <"$want" | tr -d ' ') 条，一条不少"
