package hardware

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Who holds the machine's RAM (B5090 2026-12-14, job ca2632c1): the task host's low-memory guard stopped a 4K
// SeedVR2 upscale with "the machine had 3.5 GB of RAM free", and nothing said whether the render itself had grown
// past the machine or another program (the WSL2 VM, a browser, a left-over render) had taken the RAM. ProcessMemory
// and SplitMemory answer that, so the guard's own sentence names the holders and ACT3 can tell "too big for this
// machine" from "the machine was busy".

// ProcMem is one process's resident memory (RSS on macOS/Linux, the working set on Windows).
type ProcMem struct {
	PID   int
	PPID  int
	Name  string
	Bytes uint64
}

// ProcessMemory lists every process with its resident memory. ok is false when the OS listing failed.
func ProcessMemory() ([]ProcMem, bool) { return processMemory() }

// ParsePSMemory reads `ps -A -o pid=,ppid=,rss=,comm=` (rss in KiB, the same on macOS and Linux). comm may hold
// spaces (a macOS app path): everything after the third field is the name, reduced to its last path element.
func ParsePSMemory(out string) []ProcMem {
	var ps []ProcMem
	for _, l := range strings.Split(out, "\n") {
		f := strings.Fields(l)
		if len(f) < 4 {
			continue
		}
		pid, e1 := strconv.Atoi(f[0])
		ppid, e2 := strconv.Atoi(f[1])
		kb, e3 := strconv.ParseUint(f[2], 10, 64)
		if e1 != nil || e2 != nil || e3 != nil {
			continue
		}
		name := strings.Join(f[3:], " ")
		if i := strings.LastIndex(name, "/"); i >= 0 && i < len(name)-1 {
			name = name[i+1:]
		}
		ps = append(ps, ProcMem{PID: pid, PPID: ppid, Name: name, Bytes: kb * 1024})
	}
	return ps
}

// ParseTabMemory reads lines of "pid<TAB>ppid<TAB>bytes<TAB>name" (the Windows CIM listing).
func ParseTabMemory(out string) []ProcMem {
	var ps []ProcMem
	for _, l := range strings.Split(strings.ReplaceAll(out, "\r", ""), "\n") {
		f := strings.SplitN(l, "\t", 4)
		if len(f) != 4 {
			continue
		}
		pid, e1 := strconv.Atoi(strings.TrimSpace(f[0]))
		ppid, e2 := strconv.Atoi(strings.TrimSpace(f[1]))
		b, e3 := strconv.ParseUint(strings.TrimSpace(f[2]), 10, 64)
		if e1 != nil || e2 != nil || e3 != nil {
			continue
		}
		ps = append(ps, ProcMem{PID: pid, PPID: ppid, Name: strings.TrimSpace(f[3]), Bytes: b})
	}
	return ps
}

// MemorySplit is the machine's resident memory split into one process tree (the render) and everything else.
type MemorySplit struct {
	TreeBytes  uint64
	OtherBytes uint64
	// Top is the biggest other holders, grouped by process name (24 chrome.exe processes are one line), biggest first.
	Top []NamedMem
}

// NamedMem is the memory of every process of one name.
type NamedMem struct {
	Name  string
	Count int
	Bytes uint64
}

// SplitMemory adds up root's tree (root and every descendant by parentage) against all other processes.
func SplitMemory(ps []ProcMem, root int, top int) MemorySplit {
	kids := map[int][]int{}
	for _, p := range ps {
		if p.PID != p.PPID { // pid 0 on Windows is its own parent
			kids[p.PPID] = append(kids[p.PPID], p.PID)
		}
	}
	tree := map[int]bool{root: true}
	for queue := []int{root}; len(queue) > 0; queue = queue[1:] {
		for _, k := range kids[queue[0]] {
			if !tree[k] {
				tree[k] = true
				queue = append(queue, k)
			}
		}
	}
	var s MemorySplit
	byName := map[string]*NamedMem{}
	for _, p := range ps {
		if tree[p.PID] {
			s.TreeBytes += p.Bytes
			continue
		}
		s.OtherBytes += p.Bytes
		n := byName[p.Name]
		if n == nil {
			n = &NamedMem{Name: p.Name}
			byName[p.Name] = n
		}
		n.Count++
		n.Bytes += p.Bytes
	}
	for _, n := range byName {
		s.Top = append(s.Top, *n)
	}
	sort.Slice(s.Top, func(i, j int) bool {
		if s.Top[i].Bytes != s.Top[j].Bytes {
			return s.Top[i].Bytes > s.Top[j].Bytes
		}
		return s.Top[i].Name < s.Top[j].Name
	})
	if len(s.Top) > top {
		s.Top = s.Top[:top]
	}
	return s
}

// MostlyOthers: other programs hold more resident memory than the render does.
func (s MemorySplit) MostlyOthers() bool { return s.OtherBytes > s.TreeBytes }

// String is the sentence the guard appends: "this render held 61.2 GB, other programs 52.0 GB (vmmemWSL 38.1 GB,
// chrome.exe ×24 6.2 GB, ...), held mostly by other programs".
func (s MemorySplit) String() string {
	gb := func(b uint64) string { return fmt.Sprintf("%.1f GB", float64(b)/(1<<30)) }
	var top []string
	for _, n := range s.Top {
		name := n.Name
		if n.Count > 1 {
			name = fmt.Sprintf("%s ×%d", name, n.Count)
		}
		top = append(top, name+" "+gb(n.Bytes))
	}
	who := "held mostly by this render"
	if s.MostlyOthers() {
		who = "held mostly by other programs"
	}
	out := fmt.Sprintf("this render held %s, other programs %s", gb(s.TreeBytes), gb(s.OtherBytes))
	if len(top) > 0 {
		out += " (" + strings.Join(top, ", ") + ")"
	}
	return out + ", " + who
}
