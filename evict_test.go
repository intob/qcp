package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeMissionFile puts one file in a mission directory on a drive.
func writeMissionFile(t *testing.T, base, year, slug, name, body string) {
	t.Helper()
	dir := filepath.Join(base, year, slug)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

// -evict is the only command that deletes footage, and the manifest cross-check
// is what ties the cold bytes to the hot ones. readChecksumFile returns an empty
// map for a manifest that is missing or unparseable and manifestConflicts walks
// the hot side, so a hot copy with no checksums.b3 used to report zero conflicts
// — "I could not compare" passing as "they agree" — and the cold copy qualified.
func TestQualifyBackupsNeedsHotManifest(t *testing.T) {
	hot, cold := t.TempDir(), t.TempDir()
	const (
		year = "2026"
		slug = "042_Test"
	)

	write := func(base, name, body string) {
		dir := filepath.Join(base, year, slug)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// The cold copy is beyond reproach: the file is there and the manifest
	// covers it. Only the hot manifest is in question.
	write(hot, "A.MP4", "footage")
	write(cold, "A.MP4", "footage")
	write(cold, "checksums.b3", "abc  A.MP4\n")

	cfg := Config{Drives: []DriveConfig{
		{Volume: "HOT", Path: hot, Role: "hot"},
		{Volume: "COLD", Path: cold, Role: "cold"},
	}}
	hotDir := filepath.Join(hot, year, slug)
	files, _, _, err := missionFiles(hotDir)
	if err != nil {
		t.Fatal(err)
	}
	targets := []evictTarget{{vol: "HOT", dir: hotDir, files: files}}

	backups, notes := qualifyBackups(cfg, year, slug, 42, targets, 1)
	if len(backups) > 0 {
		t.Fatalf("qualified %d cold copy/copies with no hot manifest to compare against", len(backups))
	}
	if len(notes) == 0 || !strings.Contains(notes[0], "HOT") {
		t.Fatalf("want a note naming the hot drive, got %v", notes)
	}

	// With a hot manifest that agrees, the same cold copy must still qualify.
	write(hot, "checksums.b3", "abc  A.MP4\n")
	if backups, notes = qualifyBackups(cfg, year, slug, 42, targets, 1); len(backups) != 1 {
		t.Fatalf("want the cold copy to qualify once both manifests agree, got %v", notes)
	}

	// ...and must not once they disagree.
	write(hot, "checksums.b3", "def  A.MP4\n")
	if backups, notes = qualifyBackups(cfg, year, slug, 42, targets, 1); len(backups) != 0 {
		t.Fatalf("qualified a cold copy whose manifest disagrees with the hot one")
	}
	if len(notes) == 0 || !strings.Contains(notes[0], "different hashes") {
		t.Fatalf("want a conflict note, got %v", notes)
	}
}

// -evict proves every *file* survives on cold and then removes the whole hot
// directory — which took .qcp-flags.json with it. Flags are deliberately never
// synced, so there was nothing to bring them back from: the one piece of state
// in qcp a person creates rather than derives, destroyed by the one command
// that deletes, with no warning and no way back.
//
// They are carried to the cold copies that justify the deletion instead. A
// dotfile is invisible to findFiles, checksums.b3, -verify and -check, so this
// cannot make an archive look out of date, and flagStore reads every mounted
// drive holding the mission, so -serve and -resolve pick them up from there.
func TestEvictCarriesFlagsToTheColdCopy(t *testing.T) {
	hot, cold := t.TempDir(), t.TempDir()
	const (
		year = "2026"
		slug = "042_Test"
	)
	for _, base := range []string{hot, cold} {
		writeMissionFile(t, base, year, slug, "A.MP4", "footage")
		sum, err := hashFile(filepath.Join(base, year, slug, "A.MP4"), nil)
		if err != nil {
			t.Fatal(err)
		}
		writeMissionFile(t, base, year, slug, "checksums.b3", sum+"  A.MP4\n")
	}
	hotDir := filepath.Join(hot, year, slug)
	coldDir := filepath.Join(cold, year, slug)

	// one flag set on the hot copy, and an older one already on the cold copy
	if err := writeMissionFlags(hotDir, missionFlags{Version: 1, Flags: map[string]clipFlag{
		"A.MP4": {Colour: flagColour, At: "2026-08-25T12:00:00Z"},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := writeMissionFlags(coldDir, missionFlags{Version: 1, Flags: map[string]clipFlag{
		"B.MP4": {Colour: flagColour, At: "2026-01-01T00:00:00Z"},
	}}); err != nil {
		t.Fatal(err)
	}

	cfg := Config{Drives: []DriveConfig{
		{Volume: "HOT", Path: hot, Role: "hot"},
		{Volume: "COLD", Path: cold, Role: "cold"},
	}}
	runEvict(cfg, []int{42}, 2026, nil, 1, false, true)

	if dirExists(hotDir) {
		t.Fatalf("the hot copy was not evicted")
	}
	got, err := readMissionFlags(coldDir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Flags["A.MP4"].Colour != flagColour {
		t.Errorf("the flag on the evicted hot copy did not reach the cold one: %v", got.Flags)
	}
	if got.Flags["B.MP4"].Colour != flagColour {
		t.Errorf("carrying the flags over dropped one the cold copy already had: %v", got.Flags)
	}

	// and the merged set is what the store reads back, from cold alone
	store := &flagStore{drives: cfg.Drives}
	merged, err := store.read(2026, slug)
	if err != nil {
		t.Fatal(err)
	}
	if len(merged.Flags) != 2 {
		t.Errorf("flagStore.read after eviction = %v, want both flags", merged.Flags)
	}
}

// Two configured drives can resolve to one folder — here the cold entry is a
// symlink to the hot drive. The "cold copy" was then the hot copy itself: it
// had every file, its manifest agreed with itself, it verified, and -evict
// deleted the only copy it had just declared safe.
func TestQualifyBackupsRefusesTheHotCopyItself(t *testing.T) {
	root := t.TempDir()
	hot := filepath.Join(root, "hot")
	cold := filepath.Join(root, "cold")
	writeMissionFile(t, hot, "2026", "001_A", "a.mp4", "only copy")
	writeMissionFile(t, hot, "2026", "001_A", "checksums.b3", b3("only copy")+"  a.mp4\n")
	if err := os.Symlink(hot, cold); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Drives: []DriveConfig{
		{Volume: "HOT", Path: hot, Role: "hot"},
		{Volume: "COLD", Path: cold, Role: "cold"},
	}}
	dir := filepath.Join(hot, "2026", "001_A")
	files, _, _, err := missionFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	targets := []evictTarget{{"HOT", dir, files, 9}}

	backups, problems := qualifyBackups(cfg, "2026", "001_A", 1, targets, 1)

	if len(backups) != 0 {
		t.Fatalf("the hot copy qualified as its own backup")
	}
	if !strings.Contains(strings.Join(problems, "\n"), "same directory") {
		t.Errorf("problems = %v", problems)
	}
}

// Two entries for one cold folder must not count as two copies.
func TestQualifyBackupsCountsOneFolderOnce(t *testing.T) {
	root := t.TempDir()
	hot := filepath.Join(root, "hot")
	cold := filepath.Join(root, "cold")
	writeMissionFile(t, hot, "2026", "001_A", "a.mp4", "x")
	writeMissionFile(t, hot, "2026", "001_A", "checksums.b3", b3("x")+"  a.mp4\n")
	writeMissionFile(t, cold, "2026", "001_A", "a.mp4", "x")
	writeMissionFile(t, cold, "2026", "001_A", "checksums.b3", b3("x")+"  a.mp4\n")
	if err := os.Symlink(cold, filepath.Join(root, "cold2")); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Drives: []DriveConfig{
		{Volume: "HOT", Path: hot, Role: "hot"},
		{Volume: "COLD", Path: cold, Role: "cold"},
		{Volume: "COLD2", Path: filepath.Join(root, "cold2"), Role: "cold"},
	}}
	dir := filepath.Join(hot, "2026", "001_A")
	files, _, _, _ := missionFiles(dir)

	backups, _ := qualifyBackups(cfg, "2026", "001_A", 1, []evictTarget{{"HOT", dir, files, 1}}, 2)

	if len(backups) != 0 {
		t.Errorf("one cold folder counted as %d copies", len(backups))
	}
}

// -evict re-reads every file of the cold copies it relies on, which is a full
// verification, so a cold copy that passes is stamped as -verify would stamp
// it. One with files its manifest leaves out has not been verified in full,
// and one that fails is not stamped; neither is the hot copy, which is not read.
func TestEvictStampsTheColdCopiesItVerifies(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	root := t.TempDir()
	cfg := Config{Drives: []DriveConfig{{Volume: "HOT", Path: filepath.Join(root, "hot"), Role: "hot"}}}
	manifest := b3("clip") + "  a.mp4\n"
	writeMissionFile(t, filepath.Join(root, "hot"), "2026", "001_A", "a.mp4", "clip")
	writeMissionFile(t, filepath.Join(root, "hot"), "2026", "001_A", "checksums.b3", manifest)
	for _, c := range []struct{ name, content, extra string }{
		{"GOOD", "clip", ""},
		{"EXTRA", "clip", "unrecorded.mp4"},
		{"ROTTED", "cl1p", ""}, // the same size, so only reading it tells
	} {
		drive := filepath.Join(root, c.name)
		writeMissionFile(t, drive, "2026", "001_A", "a.mp4", c.content)
		writeMissionFile(t, drive, "2026", "001_A", "checksums.b3", manifest)
		if c.extra != "" {
			writeMissionFile(t, drive, "2026", "001_A", c.extra, "not in the manifest")
		}
		cfg.Drives = append(cfg.Drives, DriveConfig{Volume: c.name, Path: drive, Role: "cold"})
	}
	hotDir := filepath.Join(root, "hot", "2026", "001_A")
	files, _, _, err := missionFiles(hotDir)
	if err != nil {
		t.Fatal(err)
	}
	backups, problems := qualifyBackups(cfg, "2026", "001_A", 1, []evictTarget{{"HOT", hotDir, files, 4}}, 3)
	if len(problems) > 0 {
		t.Fatal(problems)
	}

	var ok bool
	captureStdout(t, func() { ok = verifyBackups([]evictPlan{{num: 1, slug: "001_A", backups: backups}}) })

	if ok {
		t.Error("a rotted cold copy passed")
	}
	dir := func(name string) string { return filepath.Join(root, name, "2026", "001_A") }
	if lastVerified(dir("GOOD")).IsZero() {
		t.Error("the cold copy that passed was not stamped")
	}
	for _, name := range []string{"EXTRA", "ROTTED", "hot"} {
		if got := lastVerified(dir(name)); !got.IsZero() {
			t.Errorf("%s was stamped %v", name, got)
		}
	}
}

// The cold copies are re-read between the look at the hot copy and its
// deletion, which can take hours. Whatever was written to the hot copy in that
// time was on no cold drive, and went with the directory.
func TestEvictKeepsAHotCopyThatChangedSinceItWasChecked(t *testing.T) {
	const slug = "001_A"
	manifest := b3("clip") + "  a.mp4\n"
	for _, c := range []struct {
		name    string
		meddle  func(t *testing.T, dir string)
		deleted bool
	}{
		{"untouched", func(*testing.T, string) {}, true},
		{"a file added", func(t *testing.T, dir string) {
			writeMissionFile(t, dir, "Exports", ".", "edit.mov", "new")
		}, false},
		{"a file rewritten at another size", func(t *testing.T, dir string) {
			writeMissionFile(t, dir, ".", ".", "a.mp4", "clip, regraded")
		}, false},
		{"a file rewritten at the same size", func(t *testing.T, dir string) {
			writeMissionFile(t, dir, ".", ".", "a.mp4", "CLIP")
			later := time.Now().Add(time.Minute)
			if err := os.Chtimes(filepath.Join(dir, "a.mp4"), later, later); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"a file taken away", func(t *testing.T, dir string) {
			if err := os.Remove(filepath.Join(dir, "a.mp4")); err != nil {
				t.Fatal(err)
			}
		}, true},
		{"junk added", func(t *testing.T, dir string) {
			writeMissionFile(t, dir, ".", ".", ".DS_Store", "x")
		}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			hot := t.TempDir()
			writeMissionFile(t, hot, "2026", slug, "a.mp4", "clip")
			writeMissionFile(t, hot, "2026", slug, "checksums.b3", manifest)
			dir := filepath.Join(hot, "2026", slug)
			files, size, _, err := missionFiles(dir)
			if err != nil {
				t.Fatal(err)
			}
			plan := evictPlan{num: 1, slug: slug, targets: []evictTarget{{"HOT", dir, files, size}}}

			c.meddle(t, dir)
			var removed, failed int
			out := captureStdout(t, func() { _, removed, failed = removeHot(plan) })

			if got := !dirExists(dir); got != c.deleted {
				t.Errorf("deleted = %v, want %v\n%s", got, c.deleted, out)
			}
			if (removed == 1) != c.deleted || (failed == 1) == c.deleted {
				t.Errorf("removed %d, failed %d, want deleted = %v", removed, failed, c.deleted)
			}
		})
	}
}

// A flag set while the cold copies are re-read has to reach them too.
func TestEvictCarriesAFlagSetSinceItWasChecked(t *testing.T) {
	hot, cold := t.TempDir(), t.TempDir()
	const slug = "001_A"
	for _, base := range []string{hot, cold} {
		writeMissionFile(t, base, "2026", slug, "a.mp4", "clip")
	}
	hotDir, coldDir := filepath.Join(hot, "2026", slug), filepath.Join(cold, "2026", slug)
	files, size, _, err := missionFiles(hotDir)
	if err != nil {
		t.Fatal(err)
	}
	plan := evictPlan{num: 1, slug: slug, targets: []evictTarget{{"HOT", hotDir, files, size}}, backups: []evictBackup{{vol: "COLD", dir: coldDir}}}

	if err := writeMissionFlags(hotDir, missionFlags{Version: 1, Flags: map[string]clipFlag{
		"a.mp4": {Colour: flagColour, At: "2026-08-25T12:00:00Z"},
	}}); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() { removeHot(plan) })

	got, err := readMissionFlags(coldDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Flags) != 1 || dirExists(hotDir) {
		t.Errorf("the cold copy has %d flags, want 1; hot copy still there: %v", len(got.Flags), dirExists(hotDir))
	}
}

// Every check was on names and on what the manifests say, and neither changes
// when a file is written over. One re-exported on a hot drive after it was
// archived passed them all, and its only copy was deleted.
func TestQualifyBackupsRefusesAHotFileOfAnotherSize(t *testing.T) {
	root := t.TempDir()
	hotA, hotB, cold := filepath.Join(root, "a"), filepath.Join(root, "b"), filepath.Join(root, "cold")
	for _, d := range []string{hotA, hotB, cold} {
		writeMissionFile(t, d, "2026", "001_A", "edit.mov", "first cut")
		writeMissionFile(t, d, "2026", "001_A", "checksums.b3", b3("first cut")+"  edit.mov\n")
	}
	cfg := Config{Drives: []DriveConfig{
		{Volume: "A", Path: hotA, Role: "hot"},
		{Volume: "B", Path: hotB, Role: "hot"},
		{Volume: "COLD", Path: cold, Role: "cold"},
	}}
	qualify := func() ([]evictBackup, []string) {
		var targets []evictTarget
		for _, d := range cfg.Drives[:2] {
			dir := filepath.Join(d.Path, "2026", "001_A")
			files, size, _, err := missionFiles(dir)
			if err != nil {
				t.Fatal(err)
			}
			targets = append(targets, evictTarget{d.name(), dir, files, size})
		}
		return qualifyBackups(cfg, "2026", "001_A", 1, targets, 1)
	}
	if backups, notes := qualify(); len(backups) != 1 {
		t.Fatalf("copies that are the same do not qualify: %v", notes)
	}
	// on either hot drive: the other still matches the archive
	for _, hot := range []string{hotA, hotB} {
		writeMissionFile(t, hot, "2026", "001_A", "edit.mov", "a longer second cut")
		backups, notes := qualify()
		if len(backups) != 0 || !strings.Contains(strings.Join(notes, "\n"), "edit.mov") {
			t.Errorf("rewritten on %s: %d backup(s) qualify, notes %v", filepath.Base(hot), len(backups), notes)
		}
		writeMissionFile(t, hot, "2026", "001_A", "edit.mov", "first cut")
	}
}
