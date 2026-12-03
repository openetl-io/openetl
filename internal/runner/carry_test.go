package runner_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/openetl-io/openetl/internal/checkpoint"
	"github.com/openetl-io/openetl/internal/runner"
)

// A record's keys that this version doesn't know, as a later version
// writes, are in the records of the attempt that restores it: on the
// record, on the stream whose read goes on, and on its split.
func TestAttemptsCarryKeysTheyDontKnow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		store := checkpoint.NewMemStore()
		log := checkpoint.NewLog(store, "org", "p")
		var plans []runner.Plan
		run := func(src ackSource) error {
			committed := make(chan uint64, 16)
			src.committed, src.acks = committed, new([]string)
			_, err := runner.RunAttempt(ctx, job(log, fmt.Sprintf("a%d", len(plans)), src, reportingFlow{plans: &plans}, committed))
			time.Sleep(time.Second)
			return err
		}
		if err := run(ackSource{pages: 4, failAfter: 2}); err == nil {
			t.Fatal("the first attempt succeeded")
		}
		key := func(r *checkpoint.Record) string {
			return fmt.Sprintf("org/p/_checkpoints/%020d-g%020d.json", r.Epoch, r.Generation)
		}
		head, err := log.Latest(ctx)
		if err != nil || head == nil {
			t.Fatal(head, err)
		}
		data, _, err := store.Get(ctx, key(head))
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]any
		if err := json.Unmarshal(data, &raw); err != nil {
			t.Fatal(err)
		}
		s := raw["streams"].(map[string]any)["s"].(map[string]any)
		split := s["splits"].([]any)[0].(map[string]any)
		raw["later"], s["later"], split["later"] = "record", "stream", "split"
		edited, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, key(head)); err != nil {
			t.Fatal(err)
		}
		if _, err := store.Create(ctx, key(head), edited); err != nil {
			t.Fatal(err)
		}

		if err := run(ackSource{pages: 4}); err != nil {
			t.Fatal(err)
		}
		next, err := log.Latest(ctx)
		if err != nil || next.Ref() == head.Ref() {
			t.Fatal("no record after the one with keys this version doesn't know", err)
		}
		data, _, err = store.Get(ctx, key(next))
		if err != nil {
			t.Fatal(err)
		}
		var got struct {
			Later   string `json:"later"`
			Streams map[string]struct {
				Later  string `json:"later"`
				Splits []struct {
					Later string `json:"later"`
				} `json:"splits"`
			} `json:"streams"`
		}
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatal(err)
		}
		st := got.Streams["s"]
		if got.Later != "record" || st.Later != "stream" || len(st.Splits) != 1 || st.Splits[0].Later != "split" {
			t.Errorf("the next record is %s", data)
		}
	})
}
