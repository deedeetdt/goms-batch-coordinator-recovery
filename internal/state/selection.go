package state

import "errors"

type outputPartition struct {
	jobID     string
	partition int
}

// Selections records which attempt won each final output partition.
// Its zero value is ready to use. The coordinator applies decisions serially.
type Selections struct {
	winners map[outputPartition]string
}

// Select returns the winning attempt. newlySelected is true only for the
// command that first selects this job's partition.
func (s *Selections) Select(jobID string, partition int, attemptID string) (winner string, newlySelected bool, err error) {
	if jobID == "" || attemptID == "" {
		return "", false, errors.New("job ID and attempt ID must be nonempty")
	}
	if partition < 0 {
		return "", false, errors.New("partition must be nonnegative")
	}

	key := outputPartition{jobID, partition}
	if winner, exists := s.winners[key]; exists {
		return winner, false, nil
	}
	if s.winners == nil {
		s.winners = make(map[outputPartition]string)
	}
	s.winners[key] = attemptID
	return attemptID, true, nil
}
