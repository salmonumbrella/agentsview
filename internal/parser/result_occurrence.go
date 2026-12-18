package parser

// ResultOccurrence tracks one call during transcript-order result pairing.
type ResultOccurrence[T any] struct {
	Call           T
	Seen, Answered bool
}

// ResultOccurrenceGroup shares the archive occurrence selector with parser evidence.
type ResultOccurrenceGroup[T any] struct {
	Latest    T
	Timed     []ResultOccurrence[T]
	ambiguous bool
}

// Choose selects the archive occurrence and reports whether its identity is unambiguous.
func (group *ResultOccurrenceGroup[T]) Choose(terminal bool) (T, bool) {
	if len(group.Timed) == 0 {
		return group.Latest, true
	}
	var seen, waiting int
	chosen := -1
	for k, c := range group.Timed {
		if c.Seen {
			seen++
			chosen = k
			if !c.Answered {
				waiting++
			}
		}
	}
	switch {
	case seen == 1:
	case seen == 0 && len(group.Timed) == 1:
		chosen = 0
	default:
		if seen == 0 {
			chosen = len(group.Timed) - 1
		}
		if waiting == 1 {
			for k, c := range group.Timed {
				if c.Seen && !c.Answered {
					chosen = k
					break
				}
			}
		}
	}
	group.Timed[chosen].Answered = group.Timed[chosen].Answered || terminal
	resolved := seen == 1 || (seen == 0 && len(group.Timed) == 1) || waiting == 1
	group.ambiguous = group.ambiguous || !resolved
	return group.Timed[chosen].Call, !group.ambiguous
}
