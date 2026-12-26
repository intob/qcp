package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// syncDrives is two hot drives and a cold one, all mounted, none holding
// anything.
func syncDrives(t *testing.T, root string) (cfg Config, t9, t7, cold string) {
	t.Helper()
	t9, t7, cold = filepath.Join(root, "t9"), filepath.Join(root, "t7"), filepath.Join(root, "cold")
	for _, d := range []string{t9, t7, cold} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return Config{Drives: []DriveConfig{
		{Volume: "T9", Path: t9, Role: "hot"},
		{Volume: "T7", Path: t7, Role: "hot"},
		{Volume: "COLD", Path: cold, Role: "cold"},
	}}, t9, t7, cold
}

// syncOut runs -sync for 2026 and returns what it reported and printed.
func syncOut(t *testing.T, cfg Config) (ok bool, out string) {
	t.Helper()
	out = captureStdout(t, func() { ok = runSync(cfg, 2026, true) })
	return ok, out
}

func wantContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Error(err)
	} else if string(got) != want {
		t.Errorf("%s holds %q, want %q", path, got, want)
	}
}

// locked sets a mode on path for as long as the test runs.
func locked(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root reads everything")
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0o755) })
}

func TestSyncFillsTheColdDriveAndThenHasNothingToDo(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg, t9, t7, cold := syncDrives(t, t.TempDir())
	// one mission the archive has none of, on both hot drives; one it has part of
	for _, hot := range []string{t9, t7} {
		writeFile(t, filepath.Join(hot, "2026", "001_A", "CARD_01", "a.mp4"), "a")
	}
	writeFile(t, filepath.Join(t7, "2026", "002_B", "old.mp4"), "old")
	writeFile(t, filepath.Join(t7, "2026", "002_B", "new.mp4"), "new")
	writeFile(t, filepath.Join(cold, "2026", "002_B", "old.mp4"), "old")
	writeFile(t, filepath.Join(cold, "2026", "002_B", "checksums.b3"), b3("old")+"  old.mp4\n")

	ok, out := syncOut(t, cfg)
	if !ok {
		t.Fatalf("sync failed\n%s", out)
	}
	wantContent(t, filepath.Join(cold, "2026", "001_A", "CARD_01", "a.mp4"), "a")
	wantContent(t, filepath.Join(cold, "2026", "002_B", "new.mp4"), "new")
	if m := readChecksumFile(filepath.Join(cold, "2026", "001_A", "checksums.b3")); len(m) != 1 || m["CARD_01/a.mp4"] != b3("a") {
		t.Errorf("the new mission's manifest is %v", m)
	}
	if m := readChecksumFile(filepath.Join(cold, "2026", "002_B", "checksums.b3")); len(m) != 2 || m["old.mp4"] != b3("old") || m["new.mp4"] != b3("new") {
		t.Errorf("the filled-in mission's manifest is %v", m)
	}

	ok, out = syncOut(t, cfg)
	if !ok || !strings.Contains(out, "all drives are in sync") {
		t.Errorf("a second run: ok = %v\n%s", ok, out)
	}
}

func TestSyncNeedsAHotAndAColdDrive(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg, t9, t7, cold := syncDrives(t, t.TempDir())
	writeFile(t, filepath.Join(t9, "2026", "001_A", "a.mp4"), "a")

	outOfRange := cfg
	outOfRange.Drives = append([]DriveConfig(nil), cfg.Drives...)
	outOfRange.Drives[2].YearTo = 2025
	if ok, out := syncOut(t, outOfRange); ok || exists(filepath.Join(cold, "2026")) {
		t.Errorf("synced to a drive that does not hold 2026: ok = %v\n%s", ok, out)
	}
	os.RemoveAll(cold)
	if ok, out := syncOut(t, cfg); ok || !strings.Contains(out, "no cold drives mounted") {
		t.Errorf("with no cold drive: ok = %v\n%s", ok, out)
	}
	os.MkdirAll(cold, 0o755)
	os.RemoveAll(t9)
	os.RemoveAll(t7)
	if ok, out := syncOut(t, cfg); ok || !strings.Contains(out, "no hot drives mounted") {
		t.Errorf("with no hot drive: ok = %v\n%s", ok, out)
	}
}

// A mission -sync left out was named in an ERROR or CONFLICT line and then the
// run said "all drives are in sync" and exited 0. Whatever is left out, the rest
// is synced and the run fails.
func TestSyncFailsWhenItLeavesAMissionOut(t *testing.T) {
	for _, c := range []struct {
		name   string
		spoil  func(t *testing.T, t9, t7, cold string)
		naming string
	}{
		{"the hot copies differ", func(t *testing.T, t9, t7, cold string) {
			writeFile(t, filepath.Join(t9, "2026", "001_A", "a.mp4"), "a")
			writeFile(t, filepath.Join(t7, "2026", "001_A", "a.mp4"), "another")
		}, "001_A differs"},
		{"a hot mission cannot be read", func(t *testing.T, t9, t7, cold string) {
			writeFile(t, filepath.Join(t9, "2026", "001_A", "CARD", "a.mp4"), "a")
			locked(t, filepath.Join(t9, "2026", "001_A", "CARD"), 0)
		}, "scanning 001_A"},
		{"a cold mission cannot be read", func(t *testing.T, t9, t7, cold string) {
			writeFile(t, filepath.Join(t9, "2026", "001_A", "CARD", "a.mp4"), "a")
			writeFile(t, filepath.Join(cold, "2026", "001_A", "CARD", "a.mp4"), "a")
			locked(t, filepath.Join(cold, "2026", "001_A", "CARD"), 0)
		}, "scanning 001_A"},
		{"a hot drive's year cannot be read", func(t *testing.T, t9, t7, cold string) {
			writeFile(t, filepath.Join(t9, "2026", "001_A", "a.mp4"), "a")
			locked(t, filepath.Join(t9, "2026"), 0)
		}, "T9"},
		{"a manifest cannot be written", func(t *testing.T, t9, t7, cold string) {
			writeFile(t, filepath.Join(t9, "2026", "001_A", "a.mp4"), "a")
			os.MkdirAll(filepath.Join(cold, "2026", "001_A", "checksums.b3"), 0o755)
		}, "checksums"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			cfg, t9, t7, cold := syncDrives(t, t.TempDir())
			writeFile(t, filepath.Join(t7, "2026", "002_B", "b.mp4"), "b")
			c.spoil(t, t9, t7, cold)

			ok, out := syncOut(t, cfg)

			if ok {
				t.Errorf("sync reported success\n%s", out)
			}
			if !strings.Contains(out, c.naming) {
				t.Errorf("what was left out is not named\n%s", out)
			}
			wantContent(t, filepath.Join(cold, "2026", "002_B", "b.mp4"), "b")

			// and again, now that nothing is left to copy but what is left out
			if ok, out := syncOut(t, cfg); ok && c.naming != "checksums" {
				t.Errorf("a second run reported success\n%s", out)
			}
		})
	}
}

// A cold drive's year that could not be listed was taken for one with no
// missions, so every mission was copied whole, over whatever was there and with
// no look at its size.
func TestSyncDoesNotCopyOverAYearItCannotList(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cfg, t9, _, cold := syncDrives(t, t.TempDir())
	writeFile(t, filepath.Join(t9, "2026", "001_A", "a.mp4"), "from the hot drive")
	writeFile(t, filepath.Join(cold, "2026", "001_A", "a.mp4"), "archived")
	locked(t, filepath.Join(cold, "2026"), 0o300) // entered and written to, not listed

	ok, out := syncOut(t, cfg)

	if ok {
		t.Errorf("sync reported success\n%s", out)
	}
	wantContent(t, filepath.Join(cold, "2026", "001_A", "a.mp4"), "archived")
}

// A file that failed ended the process, so -year all stopped at the first year
// with one bad file and never reached the years after it.
func TestSyncAllGoesOnAfterAYearThatFailed(t *testing.T) {
	root := fixtureDir(t)
	cfg, t9, _, cold := syncDrives(t, root)
	if !isChild(t) {
		writeFile(t, filepath.Join(t9, "2025", "001_A", "a.mp4"), "rotted")
		writeFile(t, filepath.Join(t9, "2025", "001_A", "checksums.b3"), b3("original")+"  a.mp4\n")
		// (either side of it, whichever way the years are gone through)
		writeFile(t, filepath.Join(t9, "2024", "001_B", "b.mp4"), "b")
		writeFile(t, filepath.Join(t9, "2026", "001_B", "b.mp4"), "b")
	}
	code, out := inSubprocess(t, root, func() { failing(runSyncAll(cfg, true)) })
	if code == 0 {
		t.Errorf("succeeded with a year that failed\n%s", out)
	}
	if exists(filepath.Join(cold, "2025", "001_A", "a.mp4")) {
		t.Error("the copy of the rotted file was left behind")
	}
	wantContent(t, filepath.Join(cold, "2024", "001_B", "b.mp4"), "b")
	wantContent(t, filepath.Join(cold, "2026", "001_B", "b.mp4"), "b")
}

// interrupted runs body in a child that is typing "y" to whatever it is asked,
// and returns what it printed. body sends the interrupt itself.
func interrupted(t *testing.T, dir string, body func()) string {
	t.Helper()
	if isChild(t) {
		body()
		time.Sleep(3 * time.Second) // long enough to be asked, and to answer
		os.Exit(0)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), "QCP_SUBPROCESS="+t.Name(), "QCP_FIXTURE="+dir, "HOME="+dir)
	cmd.Stdin = strings.NewReader("y\ny\ny\n")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err == nil {
		t.Errorf("the interrupt did not end it\n%s", out.String())
	}
	return out.String()
}

// The handler that offers to delete the directories a run made was never taken
// down. With -year all, an interrupt during one year reached the handler of
// every year before it, and a "y" deleted what those had synced and verified.
func TestAnInterruptDoesNotReachAYearThatIsDone(t *testing.T) {
	for _, c := range []struct {
		name string
		role string
		run  func(Config, int, bool) bool
	}{{"sync", "hot", runSync}, {"replicate", "cold", runReplicate}} {
		t.Run(c.name, func(t *testing.T) {
			root := fixtureDir(t)
			src, dst := filepath.Join(root, "src"), filepath.Join(root, "dst")
			cfg := Config{Drives: []DriveConfig{{Volume: "SRC", Path: src, Role: c.role}, {Volume: "DST", Path: dst, Role: "cold"}}}
			if !isChild(t) {
				writeFile(t, filepath.Join(src, "2025", "001_A", "a.mp4"), "a")
				os.MkdirAll(dst, 0o755)
			}
			out := interrupted(t, root, func() {
				if !c.run(cfg, 2025, true) {
					os.Exit(0)
				}
				syscall.Kill(os.Getpid(), syscall.SIGINT)
			})
			if !exists(filepath.Join(dst, "2025", "001_A", "a.mp4")) {
				t.Errorf("a year that was done was deleted\n%s", out)
			}
		})
	}
}

// An interrupt while it copies still offers to delete what this run made, and
// only that: a mission that was there already is kept.
func TestAnInterruptedSyncDeletesOnlyWhatItMade(t *testing.T) {
	root := fixtureDir(t)
	cfg, t9, _, cold := syncDrives(t, root)
	made, had := filepath.Join(cold, "2026", "001_A"), filepath.Join(cold, "2026", "002_B")
	if !isChild(t) {
		writeFile(t, filepath.Join(t9, "2026", "001_A", "a.mp4"), "a")
		// a pipe nobody writes to: the copy of it never ends
		if err := syscall.Mkfifo(filepath.Join(t9, "2026", "001_A", "z.mp4"), 0o644); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(t9, "2026", "002_B", "b.mp4"), "b")
		writeFile(t, filepath.Join(t9, "2026", "002_B", "more.mp4"), "more")
		writeFile(t, filepath.Join(had, "b.mp4"), "b")
	}
	out := interrupted(t, root, func() {
		go func() {
			for !exists(filepath.Join(made, "a.mp4")) {
				time.Sleep(5 * time.Millisecond)
			}
			syscall.Kill(os.Getpid(), syscall.SIGINT)
		}()
		runSync(cfg, 2026, true)
	})
	if exists(made) {
		t.Errorf("the partial mission was not deleted\n%s", out)
	}
	wantContent(t, filepath.Join(had, "b.mp4"), "b")
}
