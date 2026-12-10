package order

import (
	"reflect"
	"testing"
)

func TestPlan(t *testing.T) {
	members := []string{"cp-c", "cp-a", "cp-b", "cp-d"}
	cases := []struct {
		name        string
		first, last []string
		holder      string
		want        []string
		wantErr     bool
	}{
		{name: "sorted", want: []string{"cp-a", "cp-b", "cp-c", "cp-d"}},
		{name: "holder last", holder: "cp-a", want: []string{"cp-b", "cp-c", "cp-d", "cp-a"}},
		{name: "explicit last then holder", last: []string{"cp-b"}, holder: "cp-c", want: []string{"cp-a", "cp-d", "cp-b", "cp-c"}},
		{name: "first", first: []string{"cp-d"}, want: []string{"cp-d", "cp-a", "cp-b", "cp-c"}},
		{name: "holder in first still last", first: []string{"cp-a"}, holder: "cp-a", want: []string{"cp-b", "cp-c", "cp-d", "cp-a"}},
		{name: "holder outside members ignored", holder: "elsewhere", want: []string{"cp-a", "cp-b", "cp-c", "cp-d"}},
		{name: "typo", last: []string{"cp-z"}, wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := Plan(members, c.first, c.last, c.holder)
			if c.wantErr {
				if err == nil {
					t.Fatalf("want error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %v want %v", got, c.want)
			}
		})
	}
}
