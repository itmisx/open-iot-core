package meta

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func conditionalCommand(id, old, next string, exists bool) Command {
	return Command{ID: id, Kind: CmdCompareRecord,
		Condition: &RecordCondition{Exists: exists, Value: []byte(old)},
		Records:   []RecordOp{{Key: []byte("layout"), Value: []byte(next)}}}
}

func TestConditionalRecordsCompareInsideCommittedBatch(t *testing.T) {
	values := map[string][]byte{"layout-extra": []byte("not-the-key")}
	s := NewLocalStore(LocalOptions{InTransaction: func(fn func(Transaction) error) error { return fn(&testMetaTx{vals: values}) }, RevisionKey: []byte("revision")})
	defer s.Close()
	commands := []Command{
		conditionalCommand("seed-a", "", "v1", false),
		conditionalCommand("seed-b", "", "other", false),
		conditionalCommand("advance", "v1", "v2", true),
		conditionalCommand("stale", "v1", "v3", true),
	}
	var entries []CommittedEntry
	for i, cmd := range commands {
		raw, err := EncodeCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeCommand(raw)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, CommittedEntry{Revision: Revision(i + 1), Command: decoded})
	}
	if err := s.ApplyCommittedBatch(entries); err != nil {
		t.Fatal(err)
	}
	if string(values["layout"]) != "v2" || s.View().Revision() != 4 {
		t.Fatalf("values=%v revision=%d", values, s.View().Revision())
	}
	// 被比较拒绝的条目也必须推进 applied index，重放不会再次改状态。
	if rev, ok := s.AppliedRevision("stale"); !ok || rev != 4 {
		t.Fatal(rev, ok)
	}
	if err := s.ApplyCommittedBatch(entries); err != nil {
		t.Fatal(err)
	}
	if string(values["layout"]) != "v2" {
		t.Fatal(values)
	}
}

func TestConditionalRecordsEmptyIsNotAbsent(t *testing.T) {
	values := map[string][]byte{"layout": {}}
	s := NewLocalStore(LocalOptions{InTransaction: func(fn func(Transaction) error) error { return fn(&testMetaTx{vals: values}) }})
	defer s.Close()
	if _, err := s.Apply(context.Background(), conditionalCommand("absent", "", "bad", false)); err != nil {
		t.Fatal(err)
	}
	if len(values["layout"]) != 0 {
		t.Fatal("空值被当作缺失")
	}
	cmd := conditionalCommand("delete", "", "", true)
	cmd.Records[0].Delete = true
	if _, err := s.Apply(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	if _, ok := values["layout"]; ok {
		t.Fatal("条件删除未生效")
	}
	if _, err := s.Apply(context.Background(), conditionalCommand("new", "", "v1", false)); err != nil {
		t.Fatal(err)
	}
	if string(values["layout"]) != "v1" {
		t.Fatal(values)
	}
}

func TestConditionalRecordsRequireTransactionAndValidate(t *testing.T) {
	for name, alter := range map[string]func(*Command){
		"无ID":   func(c *Command) { c.ID = "" },
		"无条件":   func(c *Command) { c.Condition = nil },
		"多记录":   func(c *Command) { c.Records = append(c.Records, c.Records[0]) },
		"空键":    func(c *Command) { c.Records[0].Key = nil },
		"其他副作用": func(c *Command) { c.Shadow = []byte("shadow") },
		"错误命令":  func(c *Command) { c.Kind = CmdNop },
		"缺失带旧值": func(c *Command) { c.Condition.Value = []byte("old") },
	} {
		t.Run(name, func(t *testing.T) {
			cmd := conditionalCommand("seed", "", "v1", false)
			alter(&cmd)
			if err := cmd.Validate(); err == nil {
				t.Fatal("接受了非法命令")
			}
		})
	}
	s := NewLocalStore(LocalOptions{})
	defer s.Close()
	if _, err := s.Apply(context.Background(), conditionalCommand("seed", "", "v1", false)); err == nil {
		t.Fatal("无事务仍执行条件写入")
	}
	if CmdCompareRecord.String() != "CompareRecord" {
		t.Fatal(CmdCompareRecord.String())
	}
}

type failingConditionTx struct {
	*testMetaTx
	failure error
}

func (tx failingConditionTx) Scan([]byte, func([]byte, []byte) bool) error { return tx.failure }

func TestConditionalRecordsReadFailureIsNotAbsence(t *testing.T) {
	want := errors.New("read failure")
	values := map[string][]byte{}
	s := NewLocalStore(LocalOptions{InTransaction: func(fn func(Transaction) error) error { return fn(failingConditionTx{&testMetaTx{values}, want}) }})
	defer s.Close()
	if err := s.ApplyCommitted(conditionalCommand("seed", "", "v1", false), 1); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(values, map[string][]byte{}) || s.View().Revision() != 0 {
		t.Fatal(values)
	}
}
