package hardware

import (
	"strings"
	"testing"
)

func TestSplitMemoryNamesTheHolders(t *testing.T) {
	// B5090-like: the task host (100) runs python (101), which spawned a worker (102); WSL's VM and chrome hold the rest.
	ps := ParseTabMemory("100\t4\t20000000\tact3-taskhost.exe\r\n" +
		"101\t100\t8589934592\tpython.exe\r\n" +
		"102\t101\t2147483648\tpython.exe\r\n" +
		"200\t4\t40802189312\tvmmemWSL\r\n" +
		"300\t1\t1073741824\tchrome.exe\r\n301\t1\t1073741824\tchrome.exe\r\n" +
		"0\t0\t8192\tSystem Idle Process\r\nbad line\r\n")
	if len(ps) != 7 {
		t.Fatalf("parsed %d processes", len(ps))
	}
	s := SplitMemory(ps, 100, 2)
	if s.TreeBytes != 20000000+8589934592+2147483648 {
		t.Fatalf("tree %d", s.TreeBytes)
	}
	if !s.MostlyOthers() || len(s.Top) != 2 || s.Top[0].Name != "vmmemWSL" || s.Top[1].Count != 2 {
		t.Fatalf("split %+v", s)
	}
	got := s.String()
	for _, want := range []string{"this render held 10.0 GB", "vmmemWSL 38.0 GB", "chrome.exe ×2 2.0 GB", "held mostly by other programs"} {
		if !strings.Contains(got, want) {
			t.Fatalf("%q lacks %q", got, want)
		}
	}
	if s := SplitMemory(ps, 101, 5); s.MostlyOthers() {
		// the tree of 101 is 10 GB, everything else 42 GB: still others
	} else {
		t.Fatalf("101's tree should be the smaller side: %+v", s)
	}
}

func TestParsePSMemory(t *testing.T) {
	ps := ParsePSMemory("  1     0  12000 /sbin/launchd\n 500   1 4000000 /Applications/Google Chrome.app/Contents/MacOS/Google Chrome\n x y z w\n")
	if len(ps) != 2 || ps[1].Name != "Google Chrome" || ps[1].Bytes != 4000000*1024 || ps[1].PPID != 1 {
		t.Fatalf("%+v", ps)
	}
	s := SplitMemory(ps, 500, 5)
	if s.MostlyOthers() || !strings.Contains(s.String(), "held mostly by this render") {
		t.Fatalf("%s", s)
	}
}
