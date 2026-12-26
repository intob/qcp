package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/vbauerster/mpb/v8"
)

// evictTarget is one hot copy of a mission that would be deleted.
type evictTarget struct {
	vol   string
	dir   string
	files []fileEntry
	size  int64
}

// evictBackup is a cold copy that qualifies as the surviving copy.
type evictBackup struct {
	vol      string
	dir      string
	base     string
	manifest map[string]string // rel → hash; the authority on what must be there
	sizes    map[string]int64  // rel → size on disk, for progress only
	size     int64
	digest   string // of checksums.b3 as read here, for the verified stamp
}

// evictPlan is one mission's eviction: the hot copies to remove, the cold
// copies that justify removing them, and the flags those hot copies hold.
type evictPlan struct {
	num     int
	slug    string
	targets []evictTarget
	backups []evictBackup
	flags   missionFlags // merged across the targets, carried to the backups
}

// runEvict deletes missions from hot drives once cold copies are proven good.
//
// "Proven" means, for every cold copy relied on: every file on the hot copy is
// on that cold copy at the same size and listed in its checksums.b3, every hot
// copy has a checksums.b3 of its own, the two manifests agree wherever both mention a file, and — unless
// quick is set — every file the manifest lists is re-read from the cold drive
// and hashed. Nothing is deleted until every mission in the batch has cleared
// that bar.
func runEvict(cfg Config, missions []int, year int, from []string, minCopies int, quick, skipConf bool) {
	yearStr := strconv.Itoa(year)

	wanted := make(map[string]bool, len(from))
	for _, n := range from {
		wanted[normaliseVol(n)] = true
	}

	var plans []evictPlan
	var skipped, refused int
	for _, num := range missions {
		slug, err := findMissionSlug(cfg.Drives, yearStr, num)
		if err != nil {
			fmt.Printf("%s mission %03d: %v\n", red("ERROR"), num, err)
			refused++
			continue
		}

		// hot copies that would be removed
		var targets []evictTarget
		for _, d := range cfg.Drives {
			if d.Role != "hot" {
				continue
			}
			if len(wanted) > 0 && !wanted[normaliseVol(d.name())] {
				continue
			}
			dir := filepath.Join(d.basePath(), d.Root, yearStr, slug)
			if !dirExists(dir) {
				continue
			}
			files, _, _, err := missionFiles(dir)
			if err != nil {
				fmt.Printf("%s scanning %s on %s: %v\n", red("ERROR"), slug, bold(d.name()), err)
				refused++
				targets = nil
				break
			}
			var size int64
			for _, f := range files {
				size += f.size
			}
			targets = append(targets, evictTarget{d.name(), dir, files, size})
		}
		if len(targets) == 0 {
			fmt.Printf("%s\n", dim(fmt.Sprintf("%s not on any hot drive, nothing to evict", slug)))
			skipped++
			continue
		}

		backups, problems := qualifyBackups(cfg, yearStr, slug, num, targets, minCopies)
		if len(problems) > 0 {
			fmt.Printf("%s %s\n", red("✗"), bold(slug))
			for _, p := range problems {
				fmt.Printf("    %s\n", p)
			}
			refused++
			continue
		}
		flags, err := targetFlags(targets)
		if err != nil {
			// Same stance as flagStore.read: an unreadable flags file is not an
			// empty one. Deleting the hot copy is what makes it unrecoverable,
			// so "I could not read it" refuses here too.
			fmt.Printf("%s %s\n", red("✗"), bold(slug))
			fmt.Printf("    %s\n", err)
			refused++
			continue
		}
		plans = append(plans, evictPlan{num, slug, targets, backups, flags})
	}

	if len(plans) == 0 {
		if refused > 0 {
			exit(1, "nothing to evict")
		}
		fmt.Println(dim("nothing to evict"))
		return
	}

	printEvictPlan(plans, minCopies, quick)
	if !skipConf && !confirm() {
		exit(0, "aborted")
	}

	if !quick && !verifyBackups(plans) {
		exit(1, "cold copies failed verification — nothing deleted")
	}

	var freed int64
	var removed, failed int
	fmt.Println()
	for _, p := range plans {
		f, r, x := removeHot(p)
		freed, removed, failed = freed+f, removed+r, failed+x
	}
	fmt.Printf("\n%s %s freed from %d location(s)\n", green("✓"), fmtSize(uint64(freed)), removed)
	if failed > 0 || refused > 0 {
		quit(1)
	}
}

// removeHot deletes one mission's hot copies, once each has been looked at again.
//
// The plan was made before the cold copies were re-read, which can take hours,
// and before the question was answered. An edit exported into the mission in
// that time is on no cold drive, and a flag set in it is in no plan, and both
// went with the directory. So a hot copy that holds anything the plan did not
// see is kept, and the flags are read again before they are carried.
func removeHot(p evictPlan) (freed int64, removed, failed int) {
	flags, err := targetFlags(p.targets)
	if err != nil {
		fmt.Printf("%s reading flags for %s: %v %s\n", red("ERROR"), p.slug, err, dim("— not deleted"))
		return 0, 0, 1
	}
	p.flags = flags
	if err := carryFlags(p); err != nil {
		fmt.Printf("%s carrying flags for %s: %v %s\n", red("ERROR"), p.slug, err, dim("— not deleted"))
		return 0, 0, 1
	}
	for _, t := range p.targets {
		changed, err := changedSince(t)
		if err != nil {
			fmt.Printf("%s scanning %s again: %v %s\n", red("ERROR"), t.dir, err, dim("— not deleted"))
			failed++
			continue
		}
		if len(changed) > 0 {
			fmt.Printf("%s %s on %s: %d file(s) written since it was checked, first: %s %s\n",
				red("ERROR"), p.slug, bold(t.vol), len(changed), changed[0],
				dim("— not deleted; run -sync and -evict again"))
			failed++
			continue
		}
		if err := os.RemoveAll(t.dir); err != nil {
			fmt.Printf("%s removing %s: %v\n", red("ERROR"), t.dir, err)
			failed++
			continue
		}
		fmt.Printf("%s %s %s\n", green("✓"), dim("removed"), t.dir)
		freed += t.size
		removed++
	}
	return freed, removed, failed
}

// changedSince lists the files on a hot copy that are not as they were when it
// was scanned: new, or of another size or time. One that is gone is not listed,
// since there is nothing left of it to lose.
func changedSince(t evictTarget) ([]string, error) {
	now, err := contentFiles(t.dir)
	if err != nil {
		return nil, err
	}
	then := make(map[string]fileEntry, len(t.files))
	for _, f := range t.files {
		then[f.rel] = f
	}
	var changed []string
	for _, f := range now {
		was, ok := then[f.rel]
		if !ok || was.size != f.size || !was.mtime.Equal(f.mtime) {
			changed = append(changed, f.rel)
		}
	}
	return changed, nil
}

// targetFlags merges the flags across every hot copy about to be deleted.
func targetFlags(targets []evictTarget) (missionFlags, error) {
	all := make([]missionFlags, 0, len(targets))
	for _, t := range targets {
		f, err := readMissionFlags(t.dir)
		if err != nil {
			return missionFlags{}, fmt.Errorf("%s: %v", bold(t.vol), err)
		}
		all = append(all, f)
	}
	return mergeMissionFlags(all), nil
}

// carryFlags puts the mission's flags on the cold copies that are about to
// become its only copies, before the hot ones go.
//
// -evict proves every *file* survives on cold and then removes the whole hot
// directory, which took the flags with it — and flags are deliberately never
// synced, so there was nothing to bring them back from. They are a dotfile, so
// writing one to a cold drive is invisible to findFiles, checksums.b3, -verify
// and -check and cannot make the archive look out of date; and flagStore reads
// every mounted drive holding the mission, so -serve and -resolve pick a cold
// copy's flags up exactly like a hot one's. The cold drive is already mounted
// and being read at this point, so this costs nothing that evicting did not
// already cost.
func carryFlags(p evictPlan) error {
	if len(p.flags.Flags) == 0 {
		return nil
	}
	for _, b := range p.backups {
		cur, err := readMissionFlags(b.dir)
		if err != nil {
			return fmt.Errorf("%s: %v", bold(b.vol), err)
		}
		if err := writeMissionFlags(b.dir, mergeMissionFlags([]missionFlags{cur, p.flags})); err != nil {
			return fmt.Errorf("%s: %v", bold(b.vol), err)
		}
	}
	return nil
}

// qualifyBackups returns the cold copies that justify deleting the hot ones,
// or the reasons no set of them does.
func qualifyBackups(cfg Config, yearStr, slug string, num int, targets []evictTarget, minCopies int) ([]evictBackup, []string) {
	// every file across every hot copy must survive on cold
	hotFiles := make(map[string]bool)
	for _, t := range targets {
		for _, f := range t.files {
			hotFiles[f.rel] = true
		}
	}

	var notes []string

	// The manifest cross-check below is only worth anything if the hot copies
	// have manifests of their own: readChecksumFile yields an empty map for a
	// file that is missing or unparseable, and manifestConflicts walks the hot
	// side, so an absent hot manifest reports no conflicts rather than no
	// comparison. -evict is the only command that deletes data, so "I could
	// not compare" refuses here.
	hotManifests := make([]map[string]string, 0, len(targets))
	for _, t := range targets {
		m, err := readChecksums(filepath.Join(t.dir, "checksums.b3"))
		if err != nil {
			notes = append(notes, fmt.Sprintf("%s: %v", bold(t.vol), err))
			continue
		}
		if len(m) == 0 {
			notes = append(notes, fmt.Sprintf("%s has no checksums.b3 — run %s first",
				bold(t.vol), bold(fmt.Sprintf("-checksum %03d", num))))
			continue
		}
		hotManifests = append(hotManifests, m)
	}
	if len(notes) > 0 {
		return nil, notes
	}

	var backups []evictBackup
	for _, d := range cfg.Drives {
		if d.Role != "cold" || len(backups) >= minCopies {
			continue
		}
		base := d.basePath()
		dir := filepath.Join(base, d.Root, yearStr, slug)
		if !dirExists(dir) {
			continue
		}
		if same := sameDirAs(dir, targets, backups); same != "" {
			notes = append(notes, fmt.Sprintf("%s is the same directory as %s — not a separate copy",
				bold(d.name()), bold(same)))
			continue
		}
		// Taken before the manifest is read, so a stamp can never vouch for a
		// manifest other than the one these files were checked against.
		digest, _ := manifestDigest(dir)
		manifest, err := readChecksums(filepath.Join(dir, "checksums.b3"))
		if err != nil {
			notes = append(notes, fmt.Sprintf("%s: %v", bold(d.name()), err))
			continue
		}
		if len(manifest) == 0 {
			notes = append(notes, fmt.Sprintf("%s has no checksums.b3 — run %s first",
				bold(d.name()), bold(fmt.Sprintf("-checksum %03d", num))))
			continue
		}

		files, err := findFiles(dir)
		if err != nil {
			notes = append(notes, fmt.Sprintf("%s could not be scanned: %v", bold(d.name()), err))
			continue
		}
		sizes := make(map[string]int64, len(files))
		for _, f := range files {
			sizes[f.rel] = f.size
		}

		// Every hot file must be on the cold disk *and* in its manifest. On
		// disk, or there is nothing to keep; in the manifest, or verifying
		// that manifest proves nothing about the file being deleted.
		var uncovered []string
		for rel := range hotFiles {
			if _, ok := sizes[rel]; !ok {
				uncovered = append(uncovered, rel+" (not on disk)")
			} else if manifest[rel] == "" {
				uncovered = append(uncovered, rel+" (not in checksums.b3)")
			}
		}
		if len(uncovered) > 0 {
			sort.Strings(uncovered)
			notes = append(notes, fmt.Sprintf("%s is missing %d file(s) present on the hot drive, first: %s",
				bold(d.name()), len(uncovered), uncovered[0]))
			continue
		}

		// The manifests only say what a file was when it was hashed. One written
		// over since is on cold by name, and agreed on by both, and is not there.
		var differ []string
		for _, t := range targets {
			for _, f := range t.files {
				if sizes[f.rel] != f.size {
					differ = append(differ, fmt.Sprintf("%s on %s", f.rel, t.vol))
				}
			}
		}
		if len(differ) > 0 {
			sort.Strings(differ)
			notes = append(notes, fmt.Sprintf("%s holds %d file(s) at another size than the hot drive, first: %s — run %s",
				bold(d.name()), len(differ), differ[0], bold(fmt.Sprintf("-check %03d", num))))
			continue
		}

		// the two copies must not disagree about any file they both record
		var conflicts int
		for _, hot := range hotManifests {
			conflicts += len(manifestConflicts(hot, manifest))
		}
		if conflicts > 0 {
			notes = append(notes, fmt.Sprintf("%s records %d file(s) with different hashes than the hot copy — run %s",
				bold(d.name()), conflicts, bold(fmt.Sprintf("-check %03d", num))))
			continue
		}

		var size int64
		for rel := range manifest {
			size += sizes[rel] // absent files contribute 0 and fail on read
		}
		backups = append(backups, evictBackup{d.name(), dir, base, manifest, sizes, size, digest})
	}

	if len(backups) < minCopies {
		switch {
		case minCopies > 1:
			notes = append(notes, fmt.Sprintf("only %d of %d required cold copies qualify",
				len(backups), minCopies))
		case len(notes) == 0:
			notes = append(notes, fmt.Sprintf("no cold copy found — run %s first", bold("-sync")))
		}
		return nil, notes
	}
	return backups, nil
}

func printEvictPlan(plans []evictPlan, minCopies int, quick bool) {
	var freed int64
	width := 0
	for _, p := range plans {
		for _, t := range p.targets {
			freed += t.size
		}
		width = max(width, len(p.slug))
	}
	fmt.Printf("evict: %s mission(s), freeing %s\n\n",
		bold(strconv.Itoa(len(plans))), bold(fmtSize(uint64(freed))))
	for _, p := range plans {
		var from, keep []string
		for _, t := range p.targets {
			from = append(from, fmt.Sprintf("%s %s", t.vol, dim(fmtSize(uint64(t.size)))))
		}
		for _, b := range p.backups {
			keep = append(keep, b.vol)
		}
		fmt.Printf("  %-*s  %s %s  %s %s", width, p.slug,
			red("−"), strings.Join(from, ", "), dim("keeping"), green(strings.Join(keep, ", ")))
		if n := len(p.flags.flagged()); n > 0 {
			fmt.Printf("  %s", dim(fmt.Sprintf("· %d flag(s) carried across", n)))
		}
		fmt.Println()
	}
	fmt.Println()
	if quick {
		fmt.Printf("  %s\n", yellow("-quick: trusting checksums.b3 on the cold drives without re-reading them"))
	} else {
		now := time.Now()
		var trusted, reread int
		for _, p := range plans {
			for _, b := range p.backups {
				if _, ok := recentlyVerified(b, now); ok {
					trusted++
				} else {
					reread++
				}
			}
		}
		window := fmtDays(evictTrustsVerifiedFor)
		switch {
		case trusted == 0:
			fmt.Printf("  %s\n", dim(fmt.Sprintf("every file will be re-read and hashed on %d cold copy/copies first", minCopies)))
		case reread == 0:
			fmt.Printf("  %s\n", dim("every cold copy was verified in full within "+window+", so none is re-read"))
		default:
			fmt.Printf("  %s\n", dim(fmt.Sprintf("%d cold copy/copies verified within %s are not re-read; every file on the other %d is re-read and hashed first",
				trusted, window, reread)))
		}
	}
	fmt.Printf("  %s\n\n", dim("the hot copies are deleted only if that passes"))
}

// evictTrustsVerifiedFor is how recent a cold copy's verified stamp must be for
// -evict to rely on it instead of re-reading every file. The stamp has to be
// for the very manifest qualifyBackups checked the hot files against, so all
// it stands in for is the re-read; a file would have to rot inside the window
// to slip through, which is the risk -verify oldest exists to keep small.
const evictTrustsVerifiedFor = 7 * 24 * time.Hour

// recentlyVerified reports when a cold copy was verified, if that was within
// evictTrustsVerifiedFor and against the manifest it qualified with.
func recentlyVerified(b evictBackup, now time.Time) (time.Time, bool) {
	t := verifiedAgainst(b.dir, b.digest)
	if t.IsZero() || t.After(now) || now.Sub(t) >= evictTrustsVerifiedFor {
		return time.Time{}, false
	}
	return t, true
}

// verifyBackups re-hashes every cold copy the plans rely on, except one
// verified in full within evictTrustsVerifiedFor. The re-read is a full
// verification of each copy, so one that passes — and holds nothing its
// manifest leaves out — is stamped as -verify would stamp it, whether or not
// the eviction then goes ahead.
func verifyBackups(plans []evictPlan) bool {
	type job struct {
		backup evictBackup
		slug   string
	}
	var jobs []job
	sizeByVol := make(map[string]int64)
	baseByVol := make(map[string]string)
	var volOrder []string
	now := time.Now()
	var trusted int
	for _, p := range plans {
		for _, b := range p.backups {
			if t, ok := recentlyVerified(b, now); ok {
				fmt.Printf("  %s %s on %s %s\n", green("✓"), p.slug, bold(b.vol),
					dim("verified "+lastSeen(t)+", within "+fmtDays(evictTrustsVerifiedFor)+" — not re-read"))
				trusted++
				continue
			}
			jobs = append(jobs, job{b, p.slug})
			if _, seen := baseByVol[b.vol]; !seen {
				baseByVol[b.vol] = b.base
				volOrder = append(volOrder, b.vol)
			}
			sizeByVol[b.vol] += b.size
		}
	}
	if trusted > 0 {
		fmt.Println()
	}
	if len(jobs) == 0 {
		fmt.Printf("%s every cold copy was verified within %s\n", green("✓"), fmtDays(evictTrustsVerifiedFor))
		return true
	}

	fmt.Printf("%s\n\n", dim("verifying cold copies..."))
	volInfo := make(map[string]driveInfo)
	for _, vol := range volOrder {
		volInfo[vol] = probeDrive(baseByVol[vol])
		fmt.Printf("  %s: %s\n", bold(vol), volInfo[vol])
	}
	fmt.Println()

	p := mpb.New(mpb.WithWidth(64))
	bars := make(map[string]*barTracker, len(volOrder))
	for _, vol := range volOrder {
		bars[vol] = addBar(p, vol, sizeByVol[vol])
	}

	jobsByVol := make(map[string][]job)
	for _, j := range jobs {
		jobsByVol[j.backup.vol] = append(jobsByVol[j.backup.vol], j)
	}

	began := time.Now()
	var failed atomic.Int64
	failedIn := make(map[string]*atomic.Int64, len(jobs)) // per cold copy, keyed by its directory
	for _, j := range jobs {
		failedIn[j.backup.dir] = new(atomic.Int64)
	}
	var pools []*pool
	var submitters []func()
	for vol, volJobs := range jobsByVol {
		bar := bars[vol]
		wp := newPool(volInfo[vol].concurrency)
		pools = append(pools, wp)
		submitters = append(submitters, func() {
			for _, j := range volJobs {
				// Iterate the manifest, not the directory listing: a file the
				// manifest requires but the drive no longer holds must fail,
				// and walking the disk would silently skip it.
				rels := make([]string, 0, len(j.backup.manifest))
				for rel := range j.backup.manifest {
					rels = append(rels, rel)
				}
				sort.Strings(rels)
				for _, rel := range rels {
					want := j.backup.manifest[rel]
					path := filepath.Join(j.backup.dir, rel)
					copyFailed := failedIn[j.backup.dir]
					wp.run(func() {
						got, err := hashFile(path, bar)
						if err != nil {
							barPrintf(p, "%s %s: %v\n", red("ERROR"), path, err)
							failed.Add(1)
							copyFailed.Add(1)
							return
						}
						if got != want {
							barPrintf(p, "%s %s\n", red("FAIL:"), path)
							failed.Add(1)
							copyFailed.Add(1)
						}
					})
				}
			}
		})
	}
	submitAll(submitters)
	for _, wp := range pools {
		wp.wait()
	}
	for _, t := range bars {
		t.stop()
	}
	p.Wait()

	for _, j := range jobs {
		if failedIn[j.backup.dir].Load() == 0 && len(unrecordedOn(j.backup)) == 0 {
			stampVerified(j.backup.vol, j.backup.dir, j.backup.digest, len(j.backup.manifest), began)
		}
	}

	if n := failed.Load(); n > 0 {
		fmt.Printf("\n%s %d file(s) failed on the cold copies\n", red("ERROR"), n)
		return false
	}
	fmt.Printf("\n%s cold copies verified\n", green("✓"))
	return true
}

// fmtDays renders a whole number of days, for messages.
func fmtDays(d time.Duration) string {
	n := int(d / (24 * time.Hour))
	if n == 1 {
		return "1 day"
	}
	return fmt.Sprintf("%d days", n)
}

// unrecordedOn lists the files on a cold copy that its manifest does not
// record. -evict only needs the hot files covered, so a cold copy can qualify
// with extras of its own; it has then not been verified in full, and is not
// stamped.
func unrecordedOn(b evictBackup) []string {
	var out []string
	for rel := range b.sizes {
		if b.manifest[rel] == "" && !metadataFiles[rel] {
			out = append(out, rel)
		}
	}
	return out
}

// sameDirAs names the hot copy about to be deleted, or the cold copy already
// counted, that dir is the same directory as — or "" if it is neither.
//
// Two configured drives can resolve to one folder: a path entry and a volume
// entry for the same disk, a symlink, a copy-pasted config line. A cold copy
// that is the hot copy would then be verified and kept as the backup while the
// directory itself was deleted, and two entries for one cold folder would
// count as two copies toward -copies. Compared by the filesystem's identity
// for the directory, not by path, since the paths are what differ.
func sameDirAs(dir string, targets []evictTarget, backups []evictBackup) string {
	info, err := os.Stat(dir)
	if err != nil {
		return ""
	}
	for _, t := range targets {
		if ti, err := os.Stat(t.dir); err == nil && os.SameFile(info, ti) {
			return t.vol
		}
	}
	for _, b := range backups {
		if bi, err := os.Stat(b.dir); err == nil && os.SameFile(info, bi) {
			return b.vol
		}
	}
	return ""
}
