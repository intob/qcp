package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/vbauerster/mpb/v8"
)

// What -sync and -replicate share: both find what each cold drive is missing of
// a year, and copy it there from another drive. They differ in where a mission
// is read from, and that is all that is left in sync.go and replicate.go.

// yearDrive is a mounted drive and the missions it holds of one year.
type yearDrive struct {
	DriveConfig
	yearDir  string
	missions map[string]bool
}

// scanYear lists the missions a mounted drive holds of a year. A year the drive
// has no directory for is one with no missions; one that cannot be listed is an
// error. Taking that for no missions too had every mission planned as entirely
// absent, and so copied over what was there with no look at its size.
func scanYear(d DriveConfig, year int) (yearDrive, error) {
	y := yearDrive{d, filepath.Join(d.basePath(), d.Root, strconv.Itoa(year)), make(map[string]bool)}
	entries, err := os.ReadDir(y.yearDir)
	if err != nil && !os.IsNotExist(err) {
		return y, err
	}
	for _, e := range entries {
		if e.IsDir() && !isProxyDir(e.Name()) {
			y.missions[e.Name()] = true
		}
	}
	return y, nil
}

// missionSource is the copy of a mission that the others are filled in from.
type missionSource struct {
	vol   string
	base  string
	dir   string
	files []fileEntry
	size  int64
}

// yearJob is the files one drive is missing of one mission.
type yearJob struct {
	slug    string
	srcDir  string
	srcVol  string
	srcBase string
	dstDir  string
	dstVol  string // display name
	dstBase string // base path, for probeDrive
	files   []fileEntry
	size    int64
}

// planTransfers finds what each destination is missing of each mission, wholly
// or in part. A file that is there at another size is a conflict: it is named,
// counted and left alone. ok is false if a mission could not be looked at, and
// so was left out.
func planTransfers(dsts []yearDrive, sources map[string]missionSource) (jobs []yearJob, conflicts int, ok bool) {
	slugs := make([]string, 0, len(sources))
	for slug := range sources {
		slugs = append(slugs, slug)
	}
	sort.Strings(slugs)

	ok = true
	for _, dst := range dsts {
		for _, slug := range slugs {
			src := sources[slug]
			dstDir := filepath.Join(dst.yearDir, slug)
			if dstDir == src.dir {
				continue // this drive is the source
			}
			missing, size := src.files, src.size
			if dst.missions[slug] {
				have, err := findFiles(dstDir)
				if err != nil {
					fmt.Printf("%s scanning %s on %s: %v\n", red("ERROR"), slug, bold(dst.name()), err)
					ok = false
					continue
				}
				var differ []sizeConflict
				missing, differ = planCopy(src.files, have)
				for _, c := range differ {
					fmt.Printf("%s %s on %s: %s\n", red("CONFLICT"), slug, bold(dst.name()), c)
				}
				conflicts += len(differ)
				size = 0
				for _, f := range missing {
					size += f.size
				}
			}
			if len(missing) == 0 {
				continue
			}
			jobs = append(jobs, yearJob{
				slug:    slug,
				srcDir:  src.dir,
				srcVol:  src.vol,
				srcBase: src.base,
				dstDir:  dstDir,
				dstVol:  dst.name(),
				dstBase: dst.basePath(),
				files:   missing,
				size:    size,
			})
		}
	}
	return jobs, conflicts, ok
}

// transferRun is one run of transfer: its jobs, and what is known of the drives
// they write to, by display name.
type transferRun struct {
	ctx   context.Context
	jobs  []yearJob
	size  map[string]int64     // bytes to write, for the bars
	info  map[string]driveInfo // how many files to write at once
	volOf map[string]string    // dstDir → the drive it is on
	src   *sourceLimiter
}

// transfer copies the jobs, reads every copy back, and records those that
// verified in the destination's checksums.b3. It returns the bytes copied and
// the number of drives written to. ok is false if anything failed; what did
// copy is verified and recorded all the same, since it is on disk under its
// final name and a re-run skips it.
//
// An interrupt offers to delete the directories this run made, until it is
// done, and never one that was there before.
func transfer(jobs []yearJob) (copied int64, drives int, ok bool) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var made []string
	for _, j := range jobs {
		if !dirExists(j.dstDir) {
			made = append(made, j.dstDir)
		}
	}
	done := watchInterrupt(ctx, cancel, made)

	t := newTransferRun(ctx, jobs)
	results, copied, copyFailed := t.copy()
	sums, verifyFailed := t.verify(results)
	recorded := recordSums(sums)
	done()

	if copyFailed+verifyFailed > 0 {
		fmt.Printf("%s %d file(s) failed to copy, %d failed verification\n", red("ERROR"), copyFailed, verifyFailed)
	}
	return copied, len(t.size), recorded && copyFailed+verifyFailed == 0
}

// newTransferRun probes each drive once, says what it found, and clears what an
// interrupted run left behind.
func newTransferRun(ctx context.Context, jobs []yearJob) *transferRun {
	t := &transferRun{
		ctx:   ctx,
		jobs:  jobs,
		size:  make(map[string]int64),
		info:  make(map[string]driveInfo),
		volOf: make(map[string]string),
		src:   newSourceLimiter(),
	}
	var vols, dirs []string
	bases := make(map[string]string)
	for _, j := range jobs {
		if _, seen := t.size[j.dstVol]; !seen {
			vols = append(vols, j.dstVol)
			bases[j.dstVol] = j.dstBase
		}
		t.size[j.dstVol] += j.size
		t.volOf[j.dstDir] = j.dstVol
		t.src.add(j.srcVol, j.srcBase)
		dirs = append(dirs, j.dstDir)
	}
	fmt.Println()
	t.src.report()
	for _, vol := range vols {
		t.info[vol] = probeDrive(bases[vol])
		fmt.Printf("  %s %s: %s\n", dim("to  "), bold(vol), t.info[vol])
	}
	// Anything under a partMarker name is from a run that was killed outright:
	// job removes its own temporary when a copy fails.
	if n := sweepCopyParts(dirs); n > 0 {
		fmt.Printf("  %s cleared %d unfinished file(s) from an interrupted run\n", dim("·"), n)
	}
	return t
}

// copy copies every file, all missions in parallel, one bar and one pool per
// destination drive.
func (t *transferRun) copy() (results []*result, copied int64, failed int) {
	p, bars := t.bars("copying...")
	ops := make(map[string][]*op)
	for _, j := range t.jobs {
		ops[j.dstVol] = append(ops[j.dstVol], buildSyncOps(j.files, j.srcDir, j.srcVol, j.dstDir, bars[j.dstVol])...)
	}
	var mu sync.Mutex
	perDrive(t, ops, func(o *op) {
		release := t.src.acquire(o.srcVol)
		defer release()
		if t.ctx.Err() != nil {
			return
		}
		r := <-o.do()
		if r.err != nil {
			barPrintf(p, "%s %v\n", red("ERROR:"), r.err)
		}
		mu.Lock()
		defer mu.Unlock()
		if r.err != nil {
			failed++
			return
		}
		results = append(results, r)
		copied += r.n
	})
	t.finish(p, bars)
	return results, copied, failed
}

// verify reads every copy back and returns the checksum lines of those that
// hold, by mission directory. One that does not is deleted: see
// discardUnverified.
func (t *transferRun) verify(results []*result) (sums map[string][]string, failed int) {
	srcSums := sourceSums(t.jobs, func(j yearJob) (string, string) { return j.srcDir, j.dstDir })
	p, bars := t.bars("verifying...")
	byVol := make(map[string][]*result)
	for _, r := range results {
		vol := t.volOf[r.dstRoot]
		byVol[vol] = append(byVol[vol], r)
	}
	sums = make(map[string][]string)
	var bad atomic.Int64
	var mu sync.Mutex
	perDrive(t, byVol, func(r *result) {
		if sourceMismatch(srcSums[r.dstRoot], r) {
			barPrintf(p, "%s %s %s\n", red("FAIL:"), r.dst,
				dim("— the source no longer matches its checksums.b3; run -verify on it"))
			discardUnverified(p, r.dst)
			bad.Add(1)
			return
		}
		got, err := hashFile(r.dst, bars[t.volOf[r.dstRoot]])
		if err != nil || got != r.srcHash {
			barPrintf(p, "%s %s\n", red("FAIL:"), r.dst)
			discardUnverified(p, r.dst)
			bad.Add(1)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		sums[r.dstRoot] = append(sums[r.dstRoot], fmt.Sprintf("%s  %s", got, r.rel))
	})
	t.finish(p, bars)
	return sums, int(bad.Load())
}

// bars heads a phase and gives it one bar per destination drive.
func (t *transferRun) bars(phase string) (*mpb.Progress, map[string]*barTracker) {
	fmt.Printf("\n%s\n\n", dim(phase))
	p := mpb.NewWithContext(t.ctx, mpb.WithWidth(64))
	bars := make(map[string]*barTracker, len(t.size))
	for vol, size := range t.size {
		bars[vol] = addBar(p, vol, size)
	}
	return p, bars
}

// finish ends a phase's bars. If the run was interrupted it does not return:
// the handler ends the process once it has its answer.
func (t *transferRun) finish(p *mpb.Progress, bars map[string]*barTracker) {
	for _, b := range bars {
		b.stop()
	}
	p.Wait()
	if t.ctx.Err() != nil {
		select {}
	}
}

// perDrive runs fn over each drive's work, in a pool sized for that drive, and
// waits for all of it. Work not begun when the run is interrupted is dropped.
func perDrive[W any](t *transferRun, work map[string][]W, fn func(W)) {
	var pools []*pool
	var submit []func()
	for vol, ws := range work {
		wp := newPool(t.info[vol].concurrency)
		pools = append(pools, wp)
		submit = append(submit, func() {
			for _, w := range ws {
				wp.run(func() {
					if t.ctx.Err() == nil {
						fn(w)
					}
				})
			}
		})
	}
	submitAll(submit)
	for _, wp := range pools {
		wp.wait()
	}
}

// recordSums adds verified checksums to each mission's checksums.b3, and
// reports whether all of them were written.
func recordSums(sums map[string][]string) bool {
	ok := true
	for dir, lines := range sums {
		if err := addChecksums(filepath.Join(dir, "checksums.b3"), lines); err != nil {
			fmt.Printf("%s writing checksums: %v\n", red("ERROR"), err)
			ok = false
		}
	}
	return ok
}

// notListed says that a drive's year is left out because it could not be read.
func notListed(d yearDrive, err error) {
	fmt.Printf("%s listing %s on %s: %v %s\n", red("ERROR"), filepath.Base(d.yearDir), bold(d.name()), err, dim("— skipping the drive"))
}

func boldNames(drives []yearDrive) string {
	names := make([]string, len(drives))
	for i, d := range drives {
		names[i] = bold(d.name())
	}
	return strings.Join(names, ", ")
}
