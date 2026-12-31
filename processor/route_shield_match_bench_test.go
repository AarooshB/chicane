package processor

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

func BenchmarkRouteShieldMatch(b *testing.B) {
	now := time.Unix(1_800_000_000, 0)
	for _, count := range []int{0, 1, 16, 64} {
		store := newRouteShieldStore(nil, "", "bench")
		for i := range count {
			id := fmt.Sprintf("route-%02d", i)
			if _, _, err := store.Set(RouteShieldInput{
				ID: id, PathPrefix: "/api/" + id, Methods: []string{http.MethodPost}, Mode: RouteShieldShadowWrites,
			}, now); err != nil {
				b.Fatal(err)
			}
		}

		cases := []struct {
			name string
			path string
			want bool
		}{
			{name: "miss", path: "/api/route-00-sibling"},
		}
		if count > 0 {
			cases = append(cases, struct {
				name string
				path string
				want bool
			}{name: "match_first", path: "/api/route-00/nested", want: true})
		}
		if count > 1 {
			cases = append(cases, struct {
				name string
				path string
				want bool
			}{name: "match_last", path: fmt.Sprintf("/api/route-%02d/nested", count-1), want: true})
		}
		for _, test := range cases {
			b.Run(fmt.Sprintf("shields=%d/%s", count, test.name), func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						_, ok := store.Match(http.MethodPost, test.path, now)
						if ok != test.want {
							b.Errorf("Match(%q) = %t, want %t", test.path, ok, test.want)
							return
						}
					}
				})
			})
		}
	}
}
