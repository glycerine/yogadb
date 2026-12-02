package main

import "testing"

func TestParseCommonFlagsGBSetsFillTargetAndScalesFallbackCount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		args      []string
		wantBytes int64
		wantCount int64
	}{
		{"default UDB", nil, bytesPerGiB, 840_000},
		{"explicit 1 GiB UDB", []string{"-dataset", "udb", "-gb", "1"}, bytesPerGiB, 840_000},
		{"reference size UDB", []string{"-gb", "500"}, 500 * bytesPerGiB, 420_000_000},
		{"half GiB ZippyDB", []string{"-dataset", "zippydb", "-gb", "0.5"}, bytesPerGiB / 2, 720_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cf, _ := parseCommonFlags(tc.args)
			if cf.FillTargetBytes != tc.wantBytes {
				t.Fatalf("FillTargetBytes = %d, want %d", cf.FillTargetBytes, tc.wantBytes)
			}
			if cf.Count != tc.wantCount {
				t.Fatalf("Count = %d, want fallback %d", cf.Count, tc.wantCount)
			}
			if cf.CountExplicit {
				t.Fatal("CountExplicit = true, want false")
			}
		})
	}
}

func TestParseCommonFlagsCountOverridesGB(t *testing.T) {
	cf, _ := parseCommonFlags([]string{"-dataset", "udb", "-gb", "1", "-count", "1234"})
	if cf.Count != 1234 {
		t.Fatalf("Count = %d, want explicit -count override", cf.Count)
	}
	if !cf.CountExplicit {
		t.Fatal("CountExplicit = false, want true")
	}
	if cf.FillTargetBytes != bytesPerGiB {
		t.Fatalf("FillTargetBytes = %d, want %d", cf.FillTargetBytes, bytesPerGiB)
	}
}
