// Package order decides the sequence in which control-plane members are changed.
package order

import (
	"fmt"
	"sort"
)

// Plan sorts members: explicit First entries, then the rest by name, then explicit
// Last entries, then the lease holder (the member serving a VIP, say) at the very end.
// Unknown names in first/last are errors, so a typo cannot silently reorder a run.
func Plan(members, first, last []string, leaseHolder string) ([]string, error) {
	in := map[string]bool{}
	for _, m := range members {
		in[m] = true
	}
	for _, f := range append(append([]string{}, first...), last...) {
		if !in[f] {
			return nil, fmt.Errorf("order names %q, which is not a member", f)
		}
	}
	placed := map[string]bool{}
	var out []string
	put := func(m string) {
		if !placed[m] {
			placed[m] = true
			out = append(out, m)
		}
	}
	isLast := map[string]bool{}
	for _, l := range last {
		isLast[l] = true
	}
	holderLast := leaseHolder != "" && in[leaseHolder]
	for _, f := range first {
		if f == leaseHolder && holderLast {
			continue
		}
		put(f)
	}
	rest := append([]string{}, members...)
	sort.Strings(rest)
	for _, m := range rest {
		if isLast[m] || (holderLast && m == leaseHolder) {
			continue
		}
		put(m)
	}
	for _, l := range last {
		if holderLast && l == leaseHolder {
			continue
		}
		put(l)
	}
	if holderLast {
		put(leaseHolder)
	}
	return out, nil
}
