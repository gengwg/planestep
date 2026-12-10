package selfservice

import (
	"sort"
	"time"
)

// Slot reports whether t is inside a window and outside every exclusion, and
// when that stretch ends: the window's end or the next exclusion's start,
// whichever comes first. As with GKE's maintenance policy, exclusions win.
func (p *Policy) Slot(t time.Time) (open bool, end time.Time) {
	for _, x := range p.Exclusions {
		if !t.Before(x.From) && t.Before(x.To) {
			return false, time.Time{}
		}
	}
	lt := t.In(p.loc)
	for _, w := range p.Windows {
		// A window can run past midnight (or for days), so look back far enough
		// for a start whose window still covers t.
		for back := 0; back <= int(w.Duration.Duration/(24*time.Hour))+1; back++ {
			day := lt.AddDate(0, 0, -back)
			if !w.days[day.Weekday()] {
				continue
			}
			start, wend := w.span(day, p.loc)
			if !t.Before(start) && t.Before(wend) && wend.After(end) {
				open, end = true, wend
			}
		}
	}
	if !open {
		return false, time.Time{}
	}
	// Windows that touch or overlap (a daily 24h window, say) form one slot.
	for extended := true; extended && end.Sub(t) < 31*24*time.Hour; {
		extended = false
		le := end.In(p.loc)
		for _, w := range p.Windows {
			for back := 0; back <= int(w.Duration.Duration/(24*time.Hour))+1; back++ {
				day := le.AddDate(0, 0, -back)
				if !w.days[day.Weekday()] {
					continue
				}
				if start, wend := w.span(day, p.loc); !start.After(end) && wend.After(end) {
					end, extended = wend, true
				}
			}
		}
	}
	for _, x := range p.Exclusions {
		if x.From.After(t) && x.From.Before(end) {
			end = x.From
		}
	}
	return true, end
}

// CanStart reports whether a request may start at t: inside a slot with at least
// MinWindowLeft of it remaining.
func (p *Policy) CanStart(t time.Time) bool {
	open, end := p.Slot(t)
	return open && end.Sub(t) >= p.MinWindowLeft.Duration
}

// NextStart returns the earliest time at or after t when a request may start, or
// the zero time if there is none in the next 60 days.
func (p *Policy) NextStart(t time.Time) time.Time {
	t = t.Truncate(time.Second)
	if p.CanStart(t) {
		return t
	}
	// A start can only become possible at a window start or an exclusion's end.
	var cands []time.Time
	horizon := t.AddDate(0, 0, 60)
	lt := t.In(p.loc)
	for d := -8; d <= 61; d++ {
		day := lt.AddDate(0, 0, d)
		for _, w := range p.Windows {
			if w.days[day.Weekday()] {
				cands = append(cands, w.at(day, p.loc))
			}
		}
	}
	for _, x := range p.Exclusions {
		cands = append(cands, x.To)
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].Before(cands[j]) })
	for _, c := range cands {
		if c.After(t) && c.Before(horizon) && p.CanStart(c) {
			return c
		}
	}
	return time.Time{}
}

// at is the window's start on day's date, by the wall clock in loc, so a 14:00
// window opens at 14:00 on daylight-saving change days too.
func (w Window) at(day time.Time, loc *time.Location) time.Time {
	h, m := int(w.start/time.Hour), int(w.start%time.Hour/time.Minute)
	return time.Date(day.Year(), day.Month(), day.Day(), h, m, 0, 0, loc)
}

// span is the window on day's date with both ends by the wall clock: 14:00-17:00
// stays 14:00-17:00, and a daily 24h window stays seamless on a 23h or 25h day.
func (w Window) span(day time.Time, loc *time.Location) (time.Time, time.Time) {
	start := w.at(day, loc)
	wall := time.Date(start.Year(), start.Month(), start.Day(), start.Hour(), start.Minute(), 0, 0, time.UTC).Add(w.Duration.Duration)
	return start, time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), wall.Second(), 0, loc)
}
