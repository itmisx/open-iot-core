#!/usr/bin/env bash
# 把一个包的用例分到多个进程里同时跑（TST-383、TST-393）。
#
#   scripts/test-parallel.sh <server|cluster> <输出的 coverprofile>   门禁：带竞态检测与覆盖率
#   scripts/test-parallel.sh <server|cluster>                         make test：两样都不带
#   TEST_QUICK=1 scripts/test-parallel.sh server                      make test-quick：跳过多节点用例
#   TEST_SHARD=2/4 scripts/test-parallel.sh server <coverprofile>     CI：只跑四份里的第二份
#
# 竞态检测与覆盖率在同一遍里做（TST-387）：分成两遍时每条用例跑两次，而第二次
# 验的是同一份代码、同一组断言。
#
# 为什么是多进程而不是 t.Parallel：这些用例起的是真实集群，时间几乎都花在等
# 选举、租约与收敛上，单个进程平均用不到一个核；而放进同一个进程并行，会共享
# 包级状态与调度器，一条用例的泄漏能把另一条拖红。一条用例一个进程，谁红就是谁。
#
# **不是把期限放宽换来的**：每条用例自己的期限、断言一律不动。所以并发度取得
# 保守，对负载敏感的那几条单独跑——并发高到用例因为抢不到 CPU 而超时，门禁的
# 红就不再指向代码。
set -euo pipefail

cd "$(dirname "$0")/.."
GO=${GO:-go}
TIMEOUT=${TEST_PACKAGE_TIMEOUT:-60m}
pkg=${1:-}
out=${2:-}
case "$pkg" in
server | cluster) ;;
*) echo "用法: $0 <server|cluster> [coverprofile]" >&2; exit 2 ;;
esac
shard=${TEST_SHARD:-1/1}
[[ "$shard" =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]] && [ "${BASH_REMATCH[1]}" -le "${BASH_REMATCH[2]}" ] ||
	{ echo "TEST_SHARD 要写成 第几份/共几份，例如 2/4，现在是 $shard" >&2; exit 2; }
part=${BASH_REMATCH[1]}
parts=${BASH_REMATCH[2]}

# 独占运行的用例，写成正则，空表示没有。并行时超时、单独跑正常的才加进来。
#
# 九节点扩缩容原先在这里：一个阶段叠着跑实测到过 80 秒，离 90 秒的收敛期限太近。
# 控制连接复用与布局缓存之后（CLU-324、CLU-325）一个阶段最长约 15 秒，不再需要。
EXCLUSIVE=''

# 起三个以上真实节点、一条要跑几十秒的用例。数据在真实磁盘上时，它们同时最多占
# 一半的并发位；在内存盘上时，其余用例跑完后空出来的位也归它们（TST-391）。
#
# 瓶颈是磁盘而不是 CPU：每个节点都在逐条 fsync，三四套集群叠在一起，心跳和
# 五秒级的控制请求就会成批超时。内存盘（见下）消掉的是 macOS 上的那一份，
# Linux 与建盘失败时仍靠这条限制。清单按源码顺序排，同类用例正好挨着，不分开
# 就必然叠上（实测同一分钟里挂过三条，单独跑都正常）。漏登记的用例只是落到
# 另一路去，不会漏跑。
CLUSTER='Test(FleetAutomatic|Automatic(Placement|MetadataVoter|DataAccess)|DataAccess|FenceReplacement|SourceFence|Metadata(Voter|Cancellation)|NodeDrain|ServicePermission|Server.*Resize|Resize|PausedProcess|PlacementPolicyAPI).*'

# 约每三个核一路，上限 4。CI 的 4 核 runner 因此仍是串行，与改动之前相同。
cores=$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)
jobs=${TEST_JOBS:-$(((cores + 1) / 3))}
[ "$jobs" -ge 1 ] || jobs=1
# server 的上限是量出来的：11 核上放到 6 路，恢复类用例会超出 60 秒期限，单条也慢到
# 原来的两三倍。cluster 包的用例轻得多（103 秒里只用 9 秒 CPU），可以到 6 路。
most=4
if [ "$pkg" = cluster ] && [ "$jobs" -gt 1 ]; then
	most=6
	jobs=${TEST_JOBS:-$(((cores + 1) / 2))}
fi
[ -n "${TEST_JOBS:-}" ] || [ "$jobs" -le "$most" ] || jobs=$most

work=$(mktemp -d)
mkdir -p "$work/log" "$work/cov"
export WORK=$work TIMEOUT
mkdir "$work/claim"
if [ -n "$out" ]; then
	export COVDIR=$work/cov
	$GO test -race -cover -coverpkg=./cmd/...,./internal/... -c -o "$work/pkg.test" "./internal/$pkg"
else
	export COVDIR=
	$GO test -c -o "$work/pkg.test" "./internal/$pkg"
fi

# macOS 上把用例的数据目录放进内存盘（TEST_RAMDISK=0 关掉）。
#
# Go 在 macOS 上的 File.Sync 是 F_FULLFSYNC，它刷的是整块盘：不同进程的刷写排成
# 一队，多开几路只是排得更长，期限敏感的用例就会随机超时（TST-386）。这里换掉的
# 只是等盘的时间——用例验的是进程被杀与重启，本来就不验断电，而 Linux CI 仍跑在
# 真实磁盘上。建不成就照旧用磁盘，不让门禁依赖它。日志留在 $work，不进内存盘。
ramdev=""
ramdir=""
drop_ramdisk() {
	[ -n "$ramdev" ] || return 0
	# 刚退出的进程可能还占着卷，多试几次；只动自己建的这一块。
	for _ in 1 2 3 4 5; do
		umount -f "$ramdir" 2>/dev/null || true
		if hdiutil detach "$ramdev" -force >/dev/null 2>&1; then
			rmdir "$ramdir" 2>/dev/null || true
			return 0
		fi
		sleep 1
	done
	echo "内存盘 $ramdev 没有卸掉，请手动执行 hdiutil detach $ramdev -force" >&2
}
if [ "$(uname)" = Darwin ] && [ "${TEST_RAMDISK:-1}" != 0 ]; then
	trap drop_ramdisk EXIT
	trap 'exit 130' INT TERM
	# 4 GiB 是上限，按实际写入占用内存；四条最重的用例同时跑实测约 80 MiB。
	ramdev=$(hdiutil attach -nomount ram://8388608 2>/dev/null | awk 'NR == 1 { print $1 }') || ramdev=""
	if [ -n "$ramdev" ]; then
		ramdir=$(mktemp -d /private/tmp/openiot-test.XXXXXX)
		if newfs_hfs -v openiot-test "$ramdev" >/dev/null 2>&1 &&
			mount -t hfs -o nobrowse "$ramdev" "$ramdir" 2>/dev/null; then
			export TMPDIR=$ramdir
		else
			drop_ramdisk
			ramdev=""
		fi
	fi
	[ -n "$ramdev" ] || echo "$pkg: 内存盘没有建成，用例数据仍放磁盘，会更慢"
fi

cat >"$work/one.sh" <<'ONE'
#!/usr/bin/env bash
# 多节点清单可能有两路同时在取，mkdir 是原子的：先建成的那一路跑，另一路跳过。
mkdir "$WORK/claim/$1" 2>/dev/null || exit 0
# 覆盖率先写进自己的目录，跑完再并过去：元数据文件是同一个名字，Go 写它时的临时
# 文件只靠时间戳区分，两个进程同时退出就会撞上，把通过的用例报成失败。
[ -z "$COVDIR" ] || mkdir "$COVDIR/$1"
start=$(date +%s)
verdict=FAIL
# 名字对不上时 Go 只打一句 no tests to run 并返回 0，必须当成失败。
if "$WORK/pkg.test" -test.run "^$1\$" -test.timeout="$TIMEOUT" ${COVDIR:+"-test.gocoverdir=$COVDIR/$1"} \
	>"$WORK/log/$1" 2>&1 </dev/null && ! grep -q 'no tests to run' "$WORK/log/$1"; then
	verdict=ok
fi
if [ -n "$COVDIR" ]; then
	mv -f "$COVDIR/$1"/cov* "$COVDIR/" 2>/dev/null || verdict=FAIL
fi
echo "$verdict $(($(date +%s) - start)) $1"
ONE

# 用例读 testdata 用的是相对路径，工作目录必须与 go test 一致。
root=$PWD
cd "internal/$pkg"
"$work/pkg.test" -test.list '.*' | grep -E '^(Test|Example|Fuzz)' >"$work/all"
if [ "$pkg" = server ]; then
	: >"$work/exclusive"
	if [ -n "$EXCLUSIVE" ]; then
		grep -xE "$EXCLUSIVE" "$work/all" >"$work/exclusive" ||
			{ echo "独占清单里的用例不存在，改名后要同步 $0" >&2; exit 1; }
	fi
	# 空文件作 -f 时一条都不匹配，-v 之后就是全部。
	grep -vxFf "$work/exclusive" "$work/all" >"$work/shared"
	grep -xE "$CLUSTER" "$work/shared" >"$work/cluster" ||
		{ echo "多节点清单一条都没匹配上，改名后要同步 $0" >&2; exit 1; }
	grep -vxE "$CLUSTER" "$work/shared" >"$work/light"
else
	: >"$work/exclusive"
	: >"$work/cluster"
	cp "$work/all" "$work/light"
fi
# 快档跳过的必须说出来：只看到「全部通过」会以为多节点那一批也验过了。
if [ -n "${TEST_QUICK:-}" ] && [ "$pkg" = server ]; then
	echo "server: 快档跳过 $(cat "$work/exclusive" "$work/cluster" | wc -l | tr -d ' ') 条多节点用例，提交前要跑 make gate"
	: >"$work/exclusive"
	: >"$work/cluster"
	cp "$work/light" "$work/all"
fi

# CI 把用例分到几台机器（TST-407）：按「多节点在前、其余在后」的顺序轮流发，长的
# 那些因此摊得开。顺序只取自清单本身，各台机器各算各的也必然一致；不用耗时记录，
# 它不进仓库，各台机器拿到的不一样就会漏跑。漏没漏由 scripts/merge-shards.sh 核对。
if [ -n "${TEST_SHARD:-}" ]; then
	sort "$work/all" >"$work/full"
	cat "$work/exclusive" "$work/cluster" "$work/light" |
		awk -v n="$parts" -v i="$part" '(NR - 1) % n == i - 1' >"$work/all"
	for list in exclusive cluster light; do
		awk 'NR == FNR { mine[$1]; next } $1 in mine' "$work/all" "$work/$list" >"$work/$list.mine"
		mv "$work/$list.mine" "$work/$list"
	done
	pkg_label="$pkg 第 $shard 份"
fi

# 长的先跑：最后才轮到一条两分钟的用例时，别的位只能陪着等。耗时取自上一次运行
# 留下的记录，没有记录的排最前（新用例按「可能很长」处理）。记录只影响先后，丢了
# 或过时了不影响跑哪些用例。
durations=$root/.test-durations.$pkg
longest_first() {
	awk -v f="$durations" '
		BEGIN { while ((getline line < f) > 0) { split(line, a, " "); d[a[2]] = a[1] } }
		{ print (($1 in d) ? d[$1] : 9999), NR, $1 }' "$1" |
		sort -k1,1nr -k2,2n | awk '{ print $3 }' >"$1.sorted"
	mv "$1.sorted" "$1"
}
longest_first "$work/cluster"
longest_first "$work/light"

begin=$(date +%s)
xargs -P 1 -n 1 bash "$work/one.sh" <"$work/exclusive" >"$work/result"
if [ ! -s "$work/cluster" ]; then
	xargs -P "$jobs" -n 1 bash "$work/one.sh" <"$work/light" >>"$work/result"
elif [ "$jobs" -gt 1 ]; then
	heavy=$((jobs / 2))
	xargs -P "$heavy" -n 1 bash "$work/one.sh" <"$work/cluster" >>"$work/result" &
	xargs -P $((jobs - heavy)) -n 1 bash "$work/one.sh" <"$work/light" >>"$work/result"
	[ -z "$ramdev" ] || xargs -P $((jobs - heavy)) -n 1 bash "$work/one.sh" <"$work/cluster" >>"$work/result"
	wait
else
	cat "$work/cluster" "$work/light" | xargs -P 1 -n 1 bash "$work/one.sh" >>"$work/result"
fi
cd "$root"

want=$(wc -l <"$work/all" | tr -d ' ')
passed=$(grep -c '^ok ' "$work/result" || true)
echo "${pkg_label:-$pkg}: $passed/$want 条通过，$jobs 路并行，$(($(date +%s) - begin)) 秒"
# 判据是「通过数等于清单数」而不是「没有 FAIL」：进程没起来的那条不会留下
# 任何一行，只数 FAIL 会把漏跑当成全绿。
if [ "$passed" != "$want" ]; then
	awk '$1 == "ok" { print $3 }' "$work/result" | sort >"$work/okay"
	sort "$work/all" | comm -23 - "$work/okay" | while read -r name; do
		echo "--- FAIL: $name"
		grep -E '^(panic|FAIL)|--- FAIL|DATA RACE|_test\.go:[0-9]+:' "$work/log/$name" 2>/dev/null | cut -c1-600 | tail -15 || true
	done
	echo "（完整输出：$work/log）"
	# CI 的机器跑完就没了，上面又只摘了几行；失败用例的完整输出另存一份供上传。
	if [ -n "${TEST_SHARD:-}" ]; then
		mkdir -p test-logs
		sort "$work/all" | comm -23 - "$work/okay" | while read -r name; do
			cp "$work/log/$name" "test-logs/$name.log" 2>/dev/null || true
		done
	fi
	exit 1
fi
[ -n "${TEST_QUICK:-}" ] || [ -n "${TEST_SHARD:-}" ] || awk '{ print $2, $3 }' "$work/result" >"$durations"
if [ -n "${TEST_SHARD:-}" ] && [ -n "$out" ]; then
	cp "$work/full" "$out.all"
	awk '{ print $3 }' "$work/result" | sort >"$out.ok"
fi
[ -z "$out" ] || $GO tool covdata textfmt -i="$work/cov" -o "$out"
rm -rf "$work"
