package state_test

import (
	"testing"

	"github.com/deedeetdt/goms-batch-coordinator-recovery/internal/state"
)

func TestSelectKeepsFirstWinner(t *testing.T) {
	var selections state.Selections
	steps := []struct {
		description string
		job         string
		partition   int
		attempt     string
		wantWinner  string
		wantNew     bool
	}{
		{"initial selection", "job-1", 0, "A", "A", true},
		{"same attempt retries after lost reply", "job-1", 0, "A", "A", false},
		{"replacement attempt offers its output", "job-1", 0, "B", "A", false},
		{"another partition gets its own winner", "job-1", 1, "C", "C", true},
		{"another job also has a partition zero", "job-2", 0, "D", "D", true},
		{"original winner survives other selections", "job-1", 0, "E", "A", false},
	}
	for _, step := range steps {
		winner, isNew, err := selections.Select(step.job, step.partition, step.attempt)
		if err != nil || winner != step.wantWinner || isNew != step.wantNew {
			t.Fatalf("%s: got (%q, %t, %v), want (%q, %t, nil)",
				step.description, winner, isNew, err, step.wantWinner, step.wantNew)
		}
	}
}

func TestSelectRejectsInvalidIdentifiers(t *testing.T) {
	var selections state.Selections
	for _, tc := range []struct {
		job       string
		partition int
		attempt   string
	}{
		{"", 0, "A"},
		{"job-1", -1, "A"},
		{"job-1", 0, ""},
	} {
		winner, isNew, err := selections.Select(tc.job, tc.partition, tc.attempt)
		if err == nil || winner != "" || isNew {
			t.Fatalf("invalid selection %+v returned (%q, %t, %v)", tc, winner, isNew, err)
		}
	}
	winner, isNew, err := selections.Select("job-1", 0, "B")
	if err != nil || winner != "B" || !isNew {
		t.Fatalf("first valid attempt after rejection: got (%q, %t, %v)", winner, isNew, err)
	}
}
