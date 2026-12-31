package processor

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRouteShieldMatchDoesNotWaitForAdminLock(t *testing.T) {
	store := newRouteShieldStore(nil, "", "test")
	now := time.Unix(1_800_000_000, 0)
	if _, _, err := store.Set(RouteShieldInput{
		ID: "active", PathPrefix: "/api", Mode: RouteShieldShadowUnverified,
	}, now); err != nil {
		t.Fatal(err)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	matched := make(chan bool, 1)
	go func() {
		_, ok := store.Match(http.MethodGet, "/api/resource", now)
		matched <- ok
	}()
	select {
	case ok := <-matched:
		if !ok {
			t.Fatal("active shield did not match")
		}
	case <-time.After(time.Second):
		t.Fatal("matching an active shield waited for the admin lock")
	}
}

func TestRouteShieldMatchDifferential(t *testing.T) {
	store := newRouteShieldStore(nil, "", "test")
	model := make(map[string]RouteShield)
	rand := rand.New(rand.NewPCG(2, 3))
	now := time.Unix(1_800_000_000, 0)
	prefixes := []string{"/api", "/api/abc", "/api/ab", "/foo", "/foo/nested"}
	paths := []string{"", "/api", "/api/a", "/api/ab", "/api/abc/child", "/api/abcd", "/foo/nested", "/foo/nested-old", "/elsewhere"}
	methods := []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions, "UNKNOWN"}
	modes := []RouteShieldMode{RouteShieldShadowUnverified, RouteShieldShadowWrites, RouteShieldBlockUnverified}
	modelRank := map[RouteShieldMode]int{RouteShieldShadowUnverified: 1, RouteShieldShadowWrites: 2, RouteShieldBlockUnverified: 3}
	for step := range 2000 {
		id := fmt.Sprintf("id-%02d", rand.IntN(24))
		prefix := prefixes[rand.IntN(len(prefixes))]
		switch rand.IntN(6) {
		case 0, 1, 2:
			mode := modes[rand.IntN(len(modes))]
			var restricted []string
			if rand.IntN(2) == 0 {
				pool := methods[:7]
				if mode == RouteShieldShadowWrites {
					pool = methods[2:6]
				}
				restricted = []string{pool[rand.IntN(len(pool))]}
			}
			shield, _, err := store.Set(RouteShieldInput{
				ID: id, PathPrefix: prefix, Mode: mode, Methods: restricted,
				TTL: minRouteShieldTTL + time.Duration(rand.IntN(10))*time.Second,
			}, now)
			if err != nil {
				t.Fatal(err)
			}
			model[id] = shield
		case 3:
			if _, _, err := store.Delete(id, "", now); err != nil {
				t.Fatal(err)
			}
			delete(model, id)
		case 4:
			if _, _, err := store.Delete("", prefix, now); err != nil {
				t.Fatal(err)
			}
			for id, shield := range model {
				if shield.PathPrefix == prefix {
					delete(model, id)
				}
			}
		case 5:
			now = now.Add(time.Duration(rand.IntN(3)) * time.Second)
		}

		for range 4 {
			method := methods[rand.IntN(len(methods))]
			path := paths[rand.IntN(len(paths))]
			var want RouteShield
			for _, shield := range model {
				if shield.ExpiresAt <= now.Unix() || (path != shield.PathPrefix && !strings.HasPrefix(path, shield.PathPrefix+"/")) {
					continue
				}
				if shield.Mode == RouteShieldShadowWrites && method != http.MethodPost && method != http.MethodPut &&
					method != http.MethodPatch && method != http.MethodDelete {
					continue
				}
				if len(shield.Methods) > 0 && shield.Methods[0] != method {
					continue
				}
				switch {
				case len(shield.PathPrefix) > len(want.PathPrefix):
					want = shield
				case len(shield.PathPrefix) == len(want.PathPrefix) &&
					(modelRank[shield.Mode] > modelRank[want.Mode] ||
						(modelRank[shield.Mode] == modelRank[want.Mode] && shield.ID < want.ID)):
					want = shield
				}
			}
			got, ok := store.Match(method, path, now)
			if ok != (want.ID != "") || !reflect.DeepEqual(got, want) {
				t.Fatalf("step %d Match(%q, %q) = %+v, %t; want %+v", step, method, path, got, ok, want)
			}
		}
	}
}

func TestRouteShieldMatchConcurrentEditsAndExpiry(t *testing.T) {
	store := newRouteShieldStore(nil, "", "test")
	now := time.Unix(1_800_000_000, 0)
	later := now.Add(minRouteShieldTTL)
	fallback, _, err := store.Set(RouteShieldInput{
		ID: "fallback", PathPrefix: "/api", Mode: RouteShieldShadowUnverified, Methods: []string{http.MethodGet},
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Set(RouteShieldInput{
		ID: "expiring", PathPrefix: "/api/resource", Mode: RouteShieldBlockUnverified, TTL: minRouteShieldTTL,
	}, now); err != nil {
		t.Fatal(err)
	}
	fallback.Methods[0] = http.MethodPost

	var group sync.WaitGroup
	start := make(chan struct{})
	for writer := range 2 {
		group.Go(func() {
			<-start
			in := RouteShieldInput{
				ID: fmt.Sprintf("writer-%d", writer), PathPrefix: "/api/resource", Mode: RouteShieldBlockUnverified,
				Methods: []string{http.MethodGet},
			}
			for range 200 {
				shield, _, err := store.Set(in, later)
				if err != nil {
					t.Error(err)
					return
				}
				shield.Methods[0] = http.MethodPost
				if _, _, err := store.Delete(in.ID, "", later); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 8 {
		group.Go(func() {
			<-start
			for range 300 {
				shield, ok := store.Match(http.MethodGet, "/api/resource", later)
				if !ok || shield.ExpiresAt <= later.Unix() || len(shield.Methods) != 1 || shield.Methods[0] != http.MethodGet {
					t.Errorf("unexpected concurrent match: %+v, %t", shield, ok)
					return
				}
				switch shield.ID {
				case "fallback", "writer-0", "writer-1":
				default:
					t.Errorf("unexpected concurrent shield ID %q", shield.ID)
					return
				}
				shield.Methods[0] = http.MethodPost
			}
		})
	}
	close(start)
	group.Wait()

	shields := store.List(later)
	if len(shields) != 1 || shields[0].ID != "fallback" || shields[0].Methods[0] != http.MethodGet {
		t.Fatalf("final list = %+v, want the unmodified fallback", shields)
	}
	shields[0].Methods[0] = http.MethodPost
	if _, ok := store.Match(http.MethodGet, "/api/resource", later); !ok {
		t.Fatal("mutating the list changed the published shield")
	}
}
