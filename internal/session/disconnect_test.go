package session

import (
	"errors"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestDisconnectWillOwnership(t *testing.T) {
	r := NewRuntime(&State{Epoch: 2, ExpiryInterval: 3600, HasWill: true,
		Will: WillMsg{Payload: []byte("bye"), Props: []byte{1}}}, nil, 1)
	expiry := uint32(10)
	if err := r.ApplyDisconnect(1, &expiry, true); !errors.Is(err, cluster.ErrStaleEpoch) {
		t.Fatalf("stale disconnect: %v", err)
	}
	if _, _, ok := r.TakeWill(1); ok {
		t.Fatal("stale owner consumed will")
	}
	if st := r.CloneState(); st.ExpiryInterval != 3600 || !st.HasWill {
		t.Fatalf("stale owner changed state: %+v", st)
	}
	if err := r.ApplyDisconnect(2, &expiry, false); err != nil {
		t.Fatal(err)
	}
	w, gotExpiry, ok := r.TakeWill(2)
	if !ok || gotExpiry != 10 || string(w.Payload) != "bye" {
		t.Fatalf("will=%+v expiry=%d present=%v", w, gotExpiry, ok)
	}
	w.Payload[0] = 'X'
	w.Props[0] = 2
	if st := r.CloneState(); st.HasWill || string(st.Will.Payload) != "bye" || st.Will.Props[0] != 1 {
		t.Fatalf("consumed will aliases runtime: %+v", st)
	}
	if _, _, ok := r.TakeWill(2); ok {
		t.Fatal("will consumed twice")
	}
}
