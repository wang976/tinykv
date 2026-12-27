#!/usr/bin/env bash
# 清理 TinyKV / Raft 测试结束后遗留在 /tmp 下的临时数据目录
# (badger vlog 等, 单个目录可达 500MB+) 以及中断的 Go 构建残留.
#
# 用法:
#   ./scripts/clean_test_logs.sh          # 列出并询问确认
#   ./scripts/clean_test_logs.sh -n       # 只预览, 不删除
#   ./scripts/clean_test_logs.sh -y       # 直接删除, 不询问
#   ./scripts/clean_test_logs.sh --no-go-tmp  # 不清理 /tmp/go-build* /tmp/go-link*
set -euo pipefail

DRY_RUN=0
ASSUME_YES=0
CLEAN_GO_TMP=1

usage() {
    sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -n|--dry-run) DRY_RUN=1 ;;
        -y|--yes)     ASSUME_YES=1 ;;
        --no-go-tmp)  CLEAN_GO_TMP=0 ;;
        -h|--help)    usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
    shift
done

me="$(id -un)"

# 1. 避免在测试/编译进行中误删
if pgrep -u "$me" -f '(go test|\.test( |$))' >/dev/null 2>&1; then
    echo "检测到正在运行的 go test 或测试进程，已中止清理：" >&2
    pgrep -a -u "$me" -f '(go test|\.test( |$))' >&2
    exit 1
fi

# 2. 收集测试临时目录 (ioutil.TempDir("", prefix) 生成的 /tmp/<prefix><随机数>)
shopt -s nullglob
targets=()
# test_raftstore 集群数据: /tmp/test-raftstore<random>
for d in /tmp/test-raftstore[0-9]* \
         /tmp/tinykv_raft[0-9]* \
         /tmp/tinykv_kv[0-9]* \
         /tmp/engine_util[0-9]* \
         /tmp/snapshot[0-9]*; do
    [[ -d "$d" && -O "$d" ]] && targets+=("$d")
done

# 3. Go 构建中断残留 (/tmp/go-build* /tmp/go-link*), 仅在无 go 进程时清理
go_tmp=()
if [[ "$CLEAN_GO_TMP" -eq 1 ]]; then
    if pgrep -u "$me" -x go >/dev/null 2>&1; then
        echo "检测到正在运行的 go 进程，跳过 /tmp/go-build* 与 /tmp/go-link*。"
    else
        for d in /tmp/go-build[0-9]* /tmp/go-link[0-9]*; do
            [[ -d "$d" && -O "$d" ]] && go_tmp+=("$d")
        done
    fi
fi

all=("${targets[@]}" "${go_tmp[@]}")
if [[ ${#all[@]} -eq 0 ]]; then
    echo "没有需要清理的测试残留。"
    exit 0
fi

echo "将清理以下目录："
du -sh -- "${all[@]}"
echo "合计：$(du -sch -- "${all[@]}" | tail -n 1 | cut -f1)"

if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "(dry-run，未删除)"
    exit 0
fi

if [[ "$ASSUME_YES" -ne 1 ]]; then
    read -r -p "确认删除? [y/N] " reply
    case "$reply" in
        y|Y|yes|YES) ;;
        *) echo "已取消。"; exit 0 ;;
    esac
fi

rm -rf -- "${all[@]}"
echo "已删除 ${#all[@]} 个目录。"
