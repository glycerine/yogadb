package yogadb

import (
	"reflect"
	"strings"
	"testing"
)

func TestMemtableOrderedReads(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		DisableBackgroundFlush: true,
	})

	for _, kv := range []struct {
		key string
		val string
	}{
		{"b", "bee"},
		{"a", "aye"},
		{"c", "see"},
	} {
		mustPut(t, db, kv.key, kv.val)
	}

	got, found, _, _, err := db.sess().Get("b")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !found || string(got) != "bee" {
		t.Fatalf("Get(%q) = %q, %v; want %q, true", "b", got, found, "bee")
	}

	kvc, exact, err := db.sess().Find(GTE, "bb")
	if err != nil {
		t.Fatalf("Find(GTE): %v", err)
	}
	defer kvc.Close()
	if kvc == nil || exact || kvc.Key != "c" {
		t.Fatalf("Find(GTE, %q) = %#v, exact=%v; want key c, exact false", "bb", kvc, exact)
	}

	kvc, exact, err = db.sess().Find(LTE, "bb")
	if err != nil {
		t.Fatalf("Find(LTE): %v", err)
	}
	defer kvc.Close()
	if kvc == nil || exact || kvc.Key != "b" {
		t.Fatalf("Find(LTE, %q) = %#v, exact=%v; want key b, exact false", "bb", kvc, exact)
	}

	var asc []string
	if err := db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			asc = append(asc, key+"="+string(value))
			return true
		})
		return nil
	}); err != nil {
		t.Fatalf("View Ascend: %v", err)
	}
	if want := []string{"a=aye", "b=bee", "c=see"}; !reflect.DeepEqual(asc, want) {
		t.Fatalf("Ascend = %v, want %v", asc, want)
	}

	var desc []string
	if err := db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Descend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			desc = append(desc, key)
			return true
		})
		return nil
	}); err != nil {
		t.Fatalf("View Descend: %v", err)
	}
	if got, want := strings.Join(desc, ","), "c,b,a"; got != want {
		t.Fatalf("Descend keys = %q, want %q", got, want)
	}

	var ranged []string
	if err := db.sess().View(func(ro *ReadOnlyTx) error {
		ro.AscendRange("b", "d", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			ranged = append(ranged, key)
			return true
		})
		return nil
	}); err != nil {
		t.Fatalf("View AscendRange: %v", err)
	}
	if want := []string{"b", "c"}; !reflect.DeepEqual(ranged, want) {
		t.Fatalf("AscendRange keys = %v, want %v", ranged, want)
	}
}
