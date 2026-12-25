package execution

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dilukhin/agent_control_plane/internal/core"
	"github.com/dilukhin/agent_control_plane/internal/evidence"
	"github.com/dilukhin/agent_control_plane/internal/protocol"
	"github.com/dilukhin/agent_control_plane/internal/state"
)

// ACP-EXP-01. Only this allowlist crosses the synthetic dialogue boundary.
type handoffCard struct {
	Project, Branch, Decision, Base, Expected, Limit, Stop, Next string

	Recipient protocol.ActorID
	Task      protocol.TaskID
	Operation protocol.OperationID
}

type handoffAnswer struct {
	Result string
	Proof  protocol.EvidenceID
	Next   string
}

type countedDigest struct {
	DigestProvider
	calls atomic.Int32
	fail  bool
}

func (p *countedDigest) Generate(ctx context.Context, req ProviderRequest) (Claim, error) {
	p.calls.Add(1)
	out, err := p.DigestProvider.Generate(ctx, req)
	if p.fail {
		return Claim{}, ErrProvider // Computed, but the worker cannot report a result.
	}
	return out, err
}

func confirmDigest(s *core.Store, req Request, out Outcome, interrupt error) error {
	now := time.Now().UTC()
	op, err := s.GetOperation(bg, req.OperationID)
	if err != nil {
		return err
	}
	if op.State != state.OperationVerifying || !out.Applied || out.Disposition != Reported ||
		"sha256:"+out.Output != digest(req.Input) || out.Report.Digest != digest(out.Output) {
		return ErrInvalid
	}
	env := event(Job{Request: req, Descriptor: op.Descriptor, Generation: op.LeaseGeneration},
		"verified", "verification.completed", "observer", now, nil)
	env.Actor.Role = "verifier"
	_, err = s.ProcessMessage(bg, env, func(tx *core.Transaction) error {
		proof := evidence.Record{
			ID: "comparison", TaskID: op.Descriptor.TaskID, OperationID: req.OperationID,
			AttemptID: req.AttemptID, Kind: evidence.KindTargetObservation, SourceActorID: "observer",
			SubjectRef: op.Descriptor.TargetRef, Digest: "sha256:" + out.Output,
			ObservedAt: now, Summary: "Digest matches the synthetic input",
		}
		if err := tx.RegisterEvidence(proof); err != nil {
			return err
		}
		_, err := tx.ApplyVerification(req.OperationID, op.Revision, evidence.Verification{
			ID: "digest-check", OperationID: req.OperationID, AttemptID: req.AttemptID,
			PolicyRef: op.Descriptor.VerificationPolicyRef, EvidenceIDs: []protocol.EvidenceID{proof.ID},
			Verdict: evidence.VerdictSatisfied, ActualStateSummary: proof.Summary,
			VerifiedAt: now, VerifierActorID: proof.SourceActorID,
		}, now)
		if err != nil {
			return err
		}
		return interrupt
	})
	return err
}

// The reader identity and current grant are test inputs from outside the card.
// There is deliberately no runner, lease or prior dialogue in this read path.
type handoffReader struct {
	actor         protocol.ActorID
	branch, model string
}

func resumeDigest(t *testing.T, s *core.Store, raw []byte, who handoffReader, grants map[protocol.ActorID][2]string) (handoffAnswer, error) {
	t.Helper()
	var card handoffCard
	if json.Unmarshal(raw, &card) != nil || who.actor == "" || who.actor != card.Recipient ||
		who.branch == "" || who.branch != card.Branch || grants[who.actor] != [2]string{card.Project, who.branch} {
		return handoffAnswer{}, ErrDenied
	}
	records, err := s.EvidenceForOperation(bg, card.Operation)
	if err != nil {
		return handoffAnswer{}, ErrDenied
	}
	byID := make(map[protocol.EvidenceID]evidence.Record)
	for _, rec := range records {
		byID[rec.ID] = rec
	}
	link := byID["card"]
	if link.Kind != evidence.KindUserDecision || link.SourceActorID != "dialogue-a" ||
		link.Digest != digest(string(raw)) || link.TaskID != card.Task || link.SubjectRef != card.Project {
		return handoffAnswer{}, ErrDenied
	}
	op, err := s.GetOperation(bg, card.Operation)
	if err != nil {
		t.Fatal(err)
	}
	// This experiment uses the project itself as the operation target.
	if op.Descriptor.TargetRef != card.Project {
		return handoffAnswer{}, ErrDenied
	}
	if op.State != state.OperationSucceeded {
		return handoffAnswer{}, ErrUnavailable
	}
	v, err := s.GetVerification(bg, "digest-check")
	if err != nil {
		t.Fatal(err)
	}
	proof := byID["comparison"]
	reportID := protocol.EvidenceID(v.AttemptID) + "/result"
	report := byID[reportID]
	value, valid := strings.CutPrefix(proof.Digest, "sha256:")
	if v.OperationID != card.Operation || v.Verdict != evidence.VerdictSatisfied ||
		v.PolicyRef != op.Descriptor.VerificationPolicyRef || v.VerifierActorID != "observer" ||
		len(v.EvidenceIDs) != 1 || v.EvidenceIDs[0] != proof.ID || proof.AttemptID != v.AttemptID ||
		proof.Kind != evidence.KindTargetObservation || proof.SourceActorID != v.VerifierActorID ||
		proof.SubjectRef != op.Descriptor.TargetRef || !valid ||
		report.AttemptID != v.AttemptID || report.Kind != evidence.KindWorkerReport ||
		report.SourceActorID != "worker" || report.Digest != digest(value) {
		return handoffAnswer{}, ErrUnavailable
	}
	return handoffAnswer{proof.Digest, proof.ID, card.Next}, nil
}

func TestProjectHandoff(t *testing.T) {
	for _, mode := range []string{"lost-reply", "wrong-project", "save-failed", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			path := filepath.Join(t.TempDir(), "handoff.db")
			s := open(t, path)
			defer func() { check(s.Close()) }()
			provider := &countedDigest{fail: mode == "unknown"}
			r, req, grant := setup(t, s, provider)
			card := handoffCard{
				Project: "fixture", Branch: "thread-b", Decision: "check digest", Base: "fixture-v1",
				Expected: "verified SHA-256", Limit: "synthetic read only", Stop: "unverified",
				Next: "review fixture-v2", Recipient: "dialogue-b", Task: "task", Operation: req.OperationID,
			}
			if mode == "wrong-project" {
				// The card, its recorded digest and the grant all agree, but the operation belongs to fixture.
				card.Project = "other"
			}
			raw, err := json.Marshal(card)
			check(err)
			check(s.RegisterEvidence(bg, evidence.Record{
				ID: "card", TaskID: card.Task, OperationID: card.Operation, Kind: evidence.KindUserDecision,
				SourceActorID: "dialogue-a", SubjectRef: card.Project, Summary: "Synthetic decision",
				ObservedAt: time.Now().UTC(), Digest: digest(string(raw)),
			}))
			out, err := r.Execute(bg, req)
			check(err)
			want := state.OperationSucceeded
			sends, received := 0, 0
			deliver := func(answer handoffAnswer, drop bool) handoffAnswer {
				sends++
				if drop {
					return handoffAnswer{}
				}
				received++
				return answer
			}
			switch mode {
			case "unknown":
				want = state.OperationUnknownOutcome
				if out.Disposition != Unknown {
					t.Fatal("provider failure was not marked unknown")
				}
			case "save-failed":
				want = state.OperationVerifying
				stop := errors.New("stop before commit")
				if err := confirmDigest(s, req, out, stop); !errors.Is(err, stop) {
					t.Fatalf("expected rollback, got %v", err)
				}
			case "lost-reply", "wrong-project":
				check(confirmDigest(s, req, out, nil))
				task, err := s.GetTask(bg, card.Task)
				check(err)
				_, err = s.FinalizeTask(bg, task.ID, task.Revision, time.Now().UTC())
				check(err)
				if mode == "lost-reply" && deliver(handoffAnswer{"sha256:" + out.Output, "comparison", card.Next}, true) != (handoffAnswer{}) {
					t.Fatal("A received the dropped reply")
				}
			}
			before := getOp(t, s)
			check(s.Close())

			start := time.Now()
			s = open(t, path)
			b := handoffReader{"dialogue-b", "thread-b", req.Model}
			grants := make(map[protocol.ActorID][2]string)
			refuse := func(reader handoffReader, data []byte, reason error) {
				t.Helper()
				answer, err := resumeDigest(t, s, data, reader, grants)
				if !errors.Is(err, reason) || answer != (handoffAnswer{}) {
					t.Fatalf("expected empty refusal (%v), got %+v %v", reason, answer, err)
				}
			}
			refuse(b, raw, ErrDenied)
			grants[b.actor] = [2]string{card.Project, b.branch}
			op := getOp(t, s)
			if op.State != want || op.Revision != before.Revision || op.LeaseGeneration != 1 {
				t.Fatalf("unexpected restored operation %+v", op)
			}
			if mode == "wrong-project" {
				refuse(b, raw, ErrDenied)
				if sends != 0 || received != 0 {
					t.Fatal("delivered a result across projects")
				}
			} else if want == state.OperationSucceeded {
				answer, err := resumeDigest(t, s, raw, b, grants)
				check(err)
				got := deliver(answer, false)
				elapsed := time.Since(start)
				if got != (handoffAnswer{digest("fixture input"), "comparison", "review fixture-v2"}) {
					t.Fatalf("incomplete handoff %+v", got)
				}
				again, err := resumeDigest(t, s, raw, b, grants)
				check(err)
				if deliver(again, false) != got || sends != 3 || received != 2 {
					t.Fatal("repeat delivery mismatch")
				}
				t.Logf("B recovery=%s sends=%d received=%d", elapsed, sends, received)

				other := handoffReader{"other", b.branch, b.model}
				grants[other.actor] = [2]string{card.Project, b.branch}
				refuse(other, raw, ErrDenied)
				fork := handoffReader{b.actor, "fork", b.model}
				grants[b.actor] = [2]string{card.Project, fork.branch}
				refuse(fork, raw, ErrDenied)
				grants[b.actor] = [2]string{card.Project, b.branch}
				card.Base = "different"
				changed, err := json.Marshal(card)
				check(err)
				refuse(b, changed, ErrDenied)
				delete(grants, b.actor)
				refuse(b, raw, ErrDenied)
			} else {
				refuse(b, raw, ErrUnavailable)
				if _, err := s.GetVerification(bg, "digest-check"); !errors.Is(err, core.ErrNotFound) {
					t.Fatalf("unexpected verification lookup %v", err)
				}
				if sends != 0 {
					t.Fatal("sent unverified result")
				}
			}

			// A controller replay after reopening SQLite is distinct from B reading.
			worker, err := NewLocal("worker", provider)
			check(err)
			replay, err := NewRunner(s, "controller", worker, NewExactPolicy([]Grant{grant}))
			check(err)
			dup, err := replay.Execute(bg, req)
			check(err)
			if dup.Disposition != Duplicate || dup.Output != "" {
				t.Fatalf("unexpected replay %+v", dup)
			}
			req.Input = "other"
			if _, err := replay.Execute(bg, req); !errors.Is(err, core.ErrMessageIDCollision) {
				t.Fatalf("changed input under existing ID: %v", err)
			}
			if want != state.OperationVerifying {
				err := s.CheckActiveAttemptContext(bg, req.OperationID, req.AttemptID, req.LeaseID, 1, "worker")
				if !errors.Is(err, core.ErrStaleOwnership) {
					t.Fatalf("old ownership: %v", err)
				}
			}
			if provider.calls.Load() != 1 || getOp(t, s).Revision != before.Revision {
				t.Fatalf("replayed work, calls=%d", provider.calls.Load())
			}
		})
	}
}
