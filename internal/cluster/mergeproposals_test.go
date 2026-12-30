package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/lni/dragonboat/v4"
)

// splitByComma 是测试用的线格式：逗号分隔的子命令，"!" 开头表示单飞，
// "?" 开头表示解不动。真实格式是 JSON，而这段循环与格式无关。
func splitByComma(raw []byte) ([][]byte, bool, error) {
	s := string(raw)
	if strings.HasPrefix(s, "?") {
		return nil, false, errors.New("解不动")
	}
	solo := strings.HasPrefix(s, "!")
	if solo {
		s = s[1:]
	}
	var parts [][]byte
	for _, p := range strings.Split(s, ",") {
		parts = append(parts, []byte(p))
	}
	return parts, solo, nil
}

func joinByPipe(parts [][]byte) ([]byte, error) {
	return bytes.Join(parts, []byte("|")), nil
}

func items(ss ...string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

var wideLimits = MergeLimits{MaxParts: 16, MaxBytes: 1 << 20}

func TestMergeProposalsFlattensAndRecordsWidths(t *testing.T) {
	merged, widths, consumed, err := MergeProposals(
		items("a", "b,c", "d"), wideLimits, splitByComma, joinByPipe)
	if err != nil {
		t.Fatal(err)
	}
	if consumed != 3 || !slices.Equal(widths, []uint8{1, 2, 1}) {
		t.Fatalf("consumed=%d widths=%v", consumed, widths)
	}
	// 宽度要按**原始输入**的位置记，而不是按展平后的条数：判定位正是
	// 按这个切回每个请求的。
	if string(merged) != "a|b|c|d" {
		t.Fatalf("merged=%s", merged)
	}
}

func TestMergeProposalsEmptyInput(t *testing.T) {
	if _, _, _, err := MergeProposals(nil, wideLimits, splitByComma, joinByPipe); !errors.Is(err, ErrNoMergeItems) {
		t.Fatalf("空输入 = %v，期望 ErrNoMergeItems", err)
	}
}

func TestMergeProposalsKeepsSingleItemByteIdentical(t *testing.T) {
	one := items("a,b")
	merged, widths, consumed, err := MergeProposals(one, wideLimits, splitByComma, joinByPipe)
	if err != nil {
		t.Fatal(err)
	}
	// 只有一条时不重新编码：抓包看到的要是设备那条命令本身。
	if consumed != 1 || string(merged) != "a,b" || !slices.Equal(widths, []uint8{2}) {
		t.Fatalf("单条被改写: consumed=%d widths=%v raw=%s", consumed, widths, merged)
	}
}

func TestMergeProposalsFirstItemErrorFailsWholeBatch(t *testing.T) {
	_, _, consumed, err := MergeProposals(
		items("?bad", "a"), wideLimits, splitByComma, joinByPipe)
	if err == nil {
		t.Fatal("第一条解不动时应当整批失败")
	}
	// 报的条数必须是 1 而不是 0：调用方按它把错误交回等待方。
	if consumed != 1 {
		t.Fatalf("consumed=%d", consumed)
	}
}

func TestMergeProposalsLaterErrorStopsAtPrefix(t *testing.T) {
	merged, widths, consumed, err := MergeProposals(
		items("a", "b", "?bad", "c"), wideLimits, splitByComma, joinByPipe)
	if err != nil {
		t.Fatal(err)
	}
	// 坏的那一条留在队列里下一轮再提，前缀照常提交——而且**不跳过**它
	// 去取后面的 c：跳过会让同一个键的相邻两次写入换序。
	if consumed != 2 || string(merged) != "a|b" || !slices.Equal(widths, []uint8{1, 1}) {
		t.Fatalf("consumed=%d widths=%v merged=%s", consumed, widths, merged)
	}
}

func TestMergeProposalsSoloItemGoesAlone(t *testing.T) {
	// 单飞在第一位：原样提它自己。
	merged, widths, consumed, err := MergeProposals(
		items("!x,y", "a"), wideLimits, splitByComma, joinByPipe)
	if err != nil {
		t.Fatal(err)
	}
	if consumed != 1 || string(merged) != "!x,y" || !slices.Equal(widths, []uint8{2}) {
		t.Fatalf("consumed=%d widths=%v merged=%s", consumed, widths, merged)
	}
	// 单飞在中间：到它为止，它自己下一轮单独提。
	merged, widths, consumed, err = MergeProposals(
		items("a", "!x", "b"), wideLimits, splitByComma, joinByPipe)
	if err != nil {
		t.Fatal(err)
	}
	if consumed != 1 || string(merged) != "a" || !slices.Equal(widths, []uint8{1}) {
		t.Fatalf("consumed=%d widths=%v merged=%s", consumed, widths, merged)
	}
}

func TestMergeProposalsStopsAtPartAndByteCeilings(t *testing.T) {
	// 条数上限数的是逻辑命令，不是输入条数。
	_, widths, consumed, err := MergeProposals(
		items("a,b", "c,d", "e"), MergeLimits{MaxParts: 4, MaxBytes: 1 << 20},
		splitByComma, joinByPipe)
	if err != nil || consumed != 2 || !slices.Equal(widths, []uint8{2, 2}) {
		t.Fatalf("consumed=%d widths=%v err=%v", consumed, widths, err)
	}
	// 字节上限只对第二条起之后生效：第一条无论多大都必须进得去，否则
	// 它每一轮都被挡在门外，表现是那个请求永久超时。
	big := strings.Repeat("z", 64)
	merged, _, consumed, err := MergeProposals(
		items(big, "a"), MergeLimits{MaxParts: 16, MaxBytes: 8},
		splitByComma, joinByPipe)
	if err != nil || consumed != 1 || string(merged) != big {
		t.Fatalf("超限的第一条被挡住: consumed=%d err=%v", consumed, err)
	}
}

func TestMergeProposalsRejectsItemWiderThanItsBitField(t *testing.T) {
	// 一条输入声明的子命令数超过它那一段的位宽时必须报错，而不是把宽度
	// 截断——截断之后它后面每一条的判定位都错位（静默覆盖）。
	_, _, _, err := MergeProposals(
		items("a,b,c"), MergeLimits{MaxParts: 16, MaxBytes: 1 << 20, MaxPartsPerItem: 2},
		splitByComma, joinByPipe)
	if !errors.Is(err, ErrItemTooWide) {
		t.Fatalf("= %v，期望 ErrItemTooWide", err)
	}
	// 0 表示取 widths 元素能表示的上限，而不是"不限"。
	wide := make([]string, maxWidthPerItem+1)
	for i := range wide {
		wide[i] = "x"
	}
	_, _, _, err = MergeProposals(
		items(strings.Join(wide, ",")),
		MergeLimits{MaxParts: maxWidthPerItem + 8, MaxBytes: 1 << 20},
		splitByComma, joinByPipe)
	if !errors.Is(err, ErrItemTooWide) {
		t.Fatalf("= %v，期望按 %d 拦住", err, maxWidthPerItem)
	}
}

func TestMergeProposalsEmptyPartListGoesAlone(t *testing.T) {
	split := func(raw []byte) ([][]byte, bool, error) {
		if string(raw) == "empty" {
			return nil, false, nil
		}
		return splitByComma(raw)
	}
	_, widths, consumed, err := MergeProposals(
		items("empty", "a"), wideLimits, split, joinByPipe)
	if err != nil || consumed != 1 || !slices.Equal(widths, []uint8{1}) {
		t.Fatalf("consumed=%d widths=%v err=%v", consumed, widths, err)
	}
}

func TestMergeProposalsReportsJoinError(t *testing.T) {
	boom := errors.New("编不出来")
	_, _, consumed, err := MergeProposals(items("a", "b"), wideLimits, splitByComma,
		func([][]byte) ([]byte, error) { return nil, boom })
	if !errors.Is(err, boom) || consumed != 2 {
		t.Fatalf("consumed=%d err=%v", consumed, err)
	}
}

func TestShardProposalErrorOnlyDroppedIsSafeToResend(t *testing.T) {
	for _, err := range []error{dragonboat.ErrShardNotReady, fmt.Errorf("wrapped: %w", dragonboat.ErrShardNotReady)} {
		if got := shardProposalError(err); !errors.Is(got, ErrRequestUnsent) {
			t.Fatal(got)
		}
	}
	for _, err := range []error{dragonboat.ErrTimeout, context.DeadlineExceeded, dragonboat.ErrShardClosed, dragonboat.ErrRejected, errors.New("disk failure")} {
		got := shardProposalError(err)
		if errors.Is(got, ErrRequestUnsent) {
			t.Fatalf("不确定或其他失败被允许重发: %v", err)
		}
		if err == dragonboat.ErrTimeout && !errors.Is(got, ErrNoQuorum) {
			t.Fatalf("超时不可被当成可改投的非 leader 拒绝: %v", got)
		}
		if err != dragonboat.ErrTimeout && got != err {
			t.Fatalf("丢失原始错误: %v", got)
		}
	}
}
