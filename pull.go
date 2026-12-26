package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vbauerster/mpb/v8"
)

// transferSource is one resolved mission on the drive it will be copied from.
type transferSource struct {
	num     int
	slug    string
	srcDir  string
	srcVol  string
	srcBase string
	files   []fileEntry
	size    int64
}

// transferJob is the set of files one mission is missing on one destination drive.
type transferJob struct {
	slug    string
	srcDir  string
	srcVol  string
	srcBase string
	dstDir  string
	dstVol  string
	files   []fileEntry
	size    int64
}

// transferSpec describes one direction of copying between configured drives.
// -pull reads from cold drives into hot ones; -copy moves between hot drives.
type transferSpec struct {
	verb    string // shown in the plan header
	srcRole string // "cold" or "hot"
	dstRole string // "cold" or "hot"
	// dstNames, when set, restricts destinations to these drives. Naming a
	// drive is explicit, so its pull:false setting does not apply.
	dstNames []string
	noDst    string // message when no destination drive is available
}

func runPull(cfg Config, missions []int, year int, sub string, skipConf bool) {
	runTransfer(cfg, transferSpec{
		verb: "pull", srcRole: "cold", dstRole: "hot",
		noDst: "no pull-enabled hot drives mounted",
	}, missions, year, sub, skipConf)
}

func runCopy(cfg Config, missions []int, year int, sub string, to []string, skipConf bool) {
	runTransfer(cfg, transferSpec{
		verb: "copy", srcRole: "hot", dstRole: "hot", dstNames: to,
		noDst: "no other hot drives mounted to copy to",
	}, missions, year, sub, skipConf)
}

func runTransfer(cfg Config, spec transferSpec, missions []int, year int, sub string, skipConf bool) {
	yearStr := strconv.Itoa(year)

	// resolve every requested mission before copying anything, so typos and
	// unmounted archives surface up front rather than mid-batch
	var sources []transferSource
	unresolved := 0
	for _, num := range missions {
		s, err := resolveSource(cfg, spec.srcRole, yearStr, num, sub)
		if err != nil {
			fmt.Printf("%s mission %03d: %v\n", red("ERROR"), num, err)
			unresolved++
			continue
		}
		sources = append(sources, s)
	}
	if len(sources) == 0 {
		exit(1, "nothing to %s", spec.verb)
	}

	// find destination drives, and work out what each is missing across the batch
	wanted := make(map[string]bool, len(spec.dstNames))
	for _, n := range spec.dstNames {
		wanted[normaliseVol(n)] = true
	}
	var jobs []transferJob
	var dstVols []string // display names, in config order
	dstBase := make(map[string]string)
	toCopy := make(map[string]int64)
	already := make(map[string]int64)
	for _, d := range cfg.Drives {
		if d.Role != spec.dstRole {
			continue
		}
		vol := d.name()
		if len(wanted) > 0 {
			if !wanted[normaliseVol(vol)] {
				continue
			}
		} else if !d.pullAllowed() {
			continue
		}
		base := d.basePath()
		if !dirExists(base) {
			continue
		}
		// a drive that is the source of every mission in the batch is not a
		// destination at all, and listing it as "already up to date" would
		// misrepresent it
		eligible := 0
		for _, s := range sources {
			if vol != s.srcVol {
				eligible++
			}
		}
		if eligible == 0 {
			continue
		}
		dstVols = append(dstVols, vol)
		dstBase[vol] = base
		for _, s := range sources {
			if vol == s.srcVol {
				continue // this drive is the source for this mission
			}
			dir := filepath.Join(base, d.Root, yearStr, s.slug)
			var found []fileEntry
			if dirExists(dir) {
				var scanErr error
				found, scanErr = findFiles(dir)
				if scanErr != nil {
					fmt.Printf("%s scanning %s on %s: %v\n", red("ERROR"), s.slug, bold(vol), scanErr)
					unresolved++
					continue
				}
			}
			missing, conflicts := planCopy(s.files, found)
			for _, c := range conflicts {
				fmt.Printf("%s %s on %s: %s %s\n", red("CONFLICT"), s.slug, bold(vol), c, dim("— left alone; run -check and -verify"))
			}
			unresolved += len(conflicts)
			var size int64
			for _, f := range missing {
				size += f.size
			}
			for _, f := range s.files {
				already[vol] += f.size
			}
			already[vol] -= size
			toCopy[vol] += size
			if len(missing) > 0 {
				jobs = append(jobs, transferJob{s.slug, s.srcDir, s.srcVol, s.srcBase, dir, vol, missing, size})
			}
		}
	}
	if len(dstVols) == 0 {
		if len(wanted) > 0 {
			exit(1, "none of the requested drives are mounted %s drives: %s",
				spec.dstRole, strings.Join(spec.dstNames, ", "))
		}
		exit(1, "%s", spec.noDst)
	}

	printTransferPlan(spec.verb, sources, dstVols, dstBase, toCopy, already)
	if len(jobs) == 0 {
		fmt.Printf("%s\n", dim(fmt.Sprintf("all %s drives already up to date", spec.dstRole)))
		if unresolved > 0 {
			quit(1)
		}
		return
	}
	fmt.Println()
	if !skipConf && !confirm() {
		exit(0, "aborted")
	}

	// interrupt handler — only offer to delete dirs this run will create,
	// not dirs that already existed (partial-diff jobs)
	ctx, cancel := context.WithCancel(context.Background())
	var newDirs []string
	for _, j := range jobs {
		if !dirExists(j.dstDir) {
			newDirs = append(newDirs, j.dstDir)
		}
	}
	watchInterrupt(ctx, cancel, newDirs)

	// bar totals are per drive across the whole batch
	sizeByVol := make(map[string]int64)
	for _, j := range jobs {
		sizeByVol[j.dstVol] += j.size
	}
	var volOrder []string
	for _, vol := range dstVols {
		if sizeByVol[vol] > 0 {
			volOrder = append(volOrder, vol)
		}
	}

	// probe every drive involved once, and limit reads per source drive
	srcLimit := newSourceLimiter()
	for _, j := range jobs {
		srcLimit.add(j.srcVol, j.srcBase)
	}
	volInfo := make(map[string]driveInfo)
	for _, vol := range volOrder {
		volInfo[vol] = probeDrive(dstBase[vol])
	}
	fmt.Println()
	srcLimit.report()
	for _, vol := range volOrder {
		fmt.Printf("  %s %s: %s\n", dim("to  "), bold(vol), volInfo[vol])
	}

	var sweepDirs []string
	for _, j := range jobs {
		sweepDirs = append(sweepDirs, j.dstDir)
	}
	// Anything under a partMarker name is from a run that was killed outright:
	// job removes its own temporary when a copy fails.
	if n := sweepCopyParts(sweepDirs); n > 0 {
		fmt.Printf("  %s cleared %d unfinished file(s) from an interrupted run\n", dim("·"), n)
	}

	// copy — one bar per drive, all missions in parallel
	fmt.Printf("\n%s\n\n", dim("copying..."))
	p1 := mpb.NewWithContext(ctx, mpb.WithWidth(64))
	copyBars := make(map[string]*barTracker, len(volOrder))
	for _, vol := range volOrder {
		copyBars[vol] = addBar(p1, vol, sizeByVol[vol])
	}

	jobsByVol := make(map[string][]transferJob)
	for _, j := range jobs {
		jobsByVol[j.dstVol] = append(jobsByVol[j.dstVol], j)
	}

	var results []*result
	var resultsMu sync.Mutex
	var copyPools []*pool
	var copySubmit []func()
	for vol, volJobs := range jobsByVol {
		bar := copyBars[vol]
		wp := newPool(volInfo[vol].concurrency)
		copyPools = append(copyPools, wp)
		copySubmit = append(copySubmit, func() {
			for _, j := range volJobs {
				for _, f := range j.files {
					f, srcDir, srcVol, dstRoot := f, j.srcDir, j.srcVol, j.dstDir
					wp.run(func() {
						if ctx.Err() != nil {
							return
						}
						release := srcLimit.acquire(srcVol)
						defer release()
						if ctx.Err() != nil {
							return
						}
						dst := filepath.Join(dstRoot, f.rel)
						r := job(filepath.Join(srcDir, f.rel), dst, bar)
						r.dst = dst
						r.rel = f.rel
						r.dstRoot = dstRoot
						resultsMu.Lock()
						results = append(results, r)
						resultsMu.Unlock()
						if r.err != nil {
							barPrintf(p1, "%s %v\n", red("ERROR:"), r.err)
						}
					})
				}
			}
		})
	}
	submitAll(copySubmit)
	for _, wp := range copyPools {
		wp.wait()
	}
	for _, t := range copyBars {
		t.stop()
	}
	p1.Wait()
	if ctx.Err() != nil {
		select {} // interrupt handler will os.Exit once the user responds
	}

	// Files that did copy are verified and recorded even if others failed:
	// they are on disk under their final names and a re-run skips them.
	var copyFailed int
	for _, r := range results {
		if r.err != nil {
			copyFailed++
		}
	}
	srcSums := sourceSums(jobs, func(j transferJob) (string, string) { return j.srcDir, j.dstDir })

	// verify — one bar per drive
	fmt.Printf("\n%s\n\n", dim("verifying..."))
	p2 := mpb.NewWithContext(ctx, mpb.WithWidth(64))
	dstRootToVol := make(map[string]string)
	for _, j := range jobs {
		dstRootToVol[j.dstDir] = j.dstVol
	}
	verifySize := make(map[string]int64)
	for _, r := range results {
		if r.err == nil {
			verifySize[dstRootToVol[r.dstRoot]] += r.n
		}
	}
	verifyBars := make(map[string]*barTracker, len(volOrder))
	for _, vol := range volOrder {
		verifyBars[vol] = addBar(p2, vol, verifySize[vol])
	}

	var verifyFailed atomic.Int64
	newHashes := make(map[string][]string)
	var newHashesMu sync.Mutex
	resultsByVol := make(map[string][]*result)
	for _, r := range results {
		if r.err == nil {
			resultsByVol[dstRootToVol[r.dstRoot]] = append(resultsByVol[dstRootToVol[r.dstRoot]], r)
		}
	}
	var verifyPools []*pool
	var verifySubmit []func()
	for vol, rs := range resultsByVol {
		bar := verifyBars[vol]
		wp := newPool(volInfo[vol].concurrency)
		verifyPools = append(verifyPools, wp)
		verifySubmit = append(verifySubmit, func() {
			for _, r := range rs {
				r := r
				wp.run(func() {
					if ctx.Err() != nil {
						return
					}
					if sourceMismatch(srcSums[r.dstRoot], r) {
						barPrintf(p2, "%s %s %s\n", red("FAIL:"), r.dst,
							dim("— the source no longer matches its checksums.b3; run -verify on it"))
						discardUnverified(p2, r.dst)
						verifyFailed.Add(1)
						return
					}
					got, err := hashFile(r.dst, bar)
					if err != nil || got != r.srcHash {
						barPrintf(p2, "%s %s\n", red("FAIL:"), r.dst)
						discardUnverified(p2, r.dst)
						verifyFailed.Add(1)
						return
					}
					newHashesMu.Lock()
					newHashes[r.dstRoot] = append(newHashes[r.dstRoot], fmt.Sprintf("%s  %s", got, r.rel))
					newHashesMu.Unlock()
				})
			}
		})
	}
	submitAll(verifySubmit)
	for _, wp := range verifyPools {
		wp.wait()
	}
	for _, t := range verifyBars {
		t.stop()
	}
	p2.Wait()
	if ctx.Err() != nil {
		select {} // interrupt handler will os.Exit once the user responds
	}

	// merge into each mission's checksums.b3
	for dstRoot, lines := range newHashes {
		cPath := filepath.Join(dstRoot, "checksums.b3")
		if err := addChecksums(cPath, lines); err != nil {
			fmt.Printf("%s writing checksums: %v\n", red("ERROR"), err)
		}
	}
	if copyFailed > 0 || verifyFailed.Load() > 0 {
		exit(1, "%d file(s) failed to copy, %d failed verification", copyFailed, verifyFailed.Load())
	}

	pulled := make(map[string]bool)
	for _, j := range jobs {
		pulled[j.slug] = true
	}
	total := 0
	for _, r := range results {
		if r.err == nil {
			total++
		}
	}
	if len(pulled) == 1 {
		fmt.Printf("\n%s %d file(s) copied and verified\n", green("✓"), total)
	} else {
		fmt.Printf("\n%s %d file(s) copied and verified across %d mission(s)\n", green("✓"), total, len(pulled))
	}
	if unresolved > 0 {
		quit(1)
	}
}

// resolveSource locates a mission on the fullest drive of the given role that
// holds it, and lists the files to copy, restricted to sub if set.
func resolveSource(cfg Config, role, yearStr string, num int, sub string) (transferSource, error) {
	slug, err := findMissionSlug(cfg.Drives, yearStr, num)
	if err != nil {
		return transferSource{}, err
	}

	// prefer the drive with the most files, so a partially-synced drive is
	// never silently used as the source.
	//
	// The mission's content is what is listed, not everything in the directory:
	// findFiles took the source's checksums.b3 along as if it were footage, so a
	// destination's manifest was a byte copy of the source's — every entry it
	// held, including any for files that were not there to copy — rather than
	// the hashes this run verified. -sync and -replicate never carried it.
	var srcDir, srcVol, srcBase string
	var files []fileEntry
	for _, d := range cfg.Drives {
		if d.Role != role {
			continue
		}
		base := d.basePath()
		dir := filepath.Join(base, d.Root, yearStr, slug)
		if !dirExists(dir) {
			continue
		}
		found, err := contentFiles(dir)
		if err != nil {
			continue
		}
		if len(found) > len(files) {
			srcDir, srcVol, srcBase, files = dir, d.name(), base, found
		}
	}
	if srcDir == "" {
		return transferSource{}, fmt.Errorf("not found on any %s drive", role)
	}

	if sub != "" {
		if !dirExists(filepath.Join(srcDir, sub)) {
			return transferSource{}, fmt.Errorf("subfolder %q not found", sub)
		}
		prefix := sub + string(os.PathSeparator)
		var filtered []fileEntry
		for _, f := range files {
			if strings.HasPrefix(f.rel, prefix) {
				filtered = append(filtered, f)
			}
		}
		files = filtered
	}
	if len(files) == 0 {
		return transferSource{}, fmt.Errorf("no files found")
	}

	var size int64
	for _, f := range files {
		size += f.size
	}
	return transferSource{num, slug, srcDir, srcVol, srcBase, files, size}, nil
}

func printTransferPlan(verb string, sources []transferSource, dstVols []string, dstBase map[string]string, toCopy, already map[string]int64) {
	var totalSrc int64
	for _, s := range sources {
		totalSrc += s.size
	}
	if len(sources) == 1 {
		s := sources[0]
		fmt.Printf("%s: %s from %s (%s total)\n\n", verb, bold(s.slug), bold(s.srcVol), dim(fmtSize(uint64(s.size))))
	} else {
		fmt.Printf("%s: %s mission(s) (%s total)\n\n", verb, bold(strconv.Itoa(len(sources))), dim(fmtSize(uint64(totalSrc))))
		width := 0
		for _, s := range sources {
			width = max(width, len(s.slug))
		}
		for _, s := range sources {
			fmt.Printf("  %-*s  %8s  %s\n", width, s.slug, fmtSize(uint64(s.size)), dim("from "+s.srcVol))
		}
		fmt.Println()
	}
	for _, vol := range dstVols {
		if toCopy[vol] == 0 {
			fmt.Printf("  %-12s %s\n", vol, dim("already up to date"))
			continue
		}
		avail := availableBytes(dstBase[vol])
		warn := ""
		if toCopy[vol] > int64(avail) {
			warn = " ⚠ insufficient space"
		}
		fmt.Printf("  %-12s %s to copy", vol, dim(fmtSize(uint64(toCopy[vol]))))
		if already[vol] > 0 {
			fmt.Printf(", %s already present", dim(fmtSize(uint64(already[vol]))))
		}
		fmt.Printf("  (%s available)%s\n", dim(fmtSize(avail)), warn)
	}
}

// watchInterrupt cancels ctx on SIGINT, then offers to remove the directories
// this run created before exiting.
//
// The returned func ends the watch, and has to be called once the run is done
// if the process goes on: a handler left behind offers up directories that are
// finished. If an interrupt is already being dealt with it does not return,
// since the handler is about to end the process.
func watchInterrupt(ctx context.Context, cancel context.CancelFunc, newDirs []string) (done func()) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	ended := make(chan struct{})
	go func() {
		select {
		case <-sigCh:
		case ended <- struct{}{}:
			return
		}
		signal.Stop(sigCh)
		cancel()
		time.Sleep(150 * time.Millisecond)
		if len(newDirs) == 0 {
			fmt.Print("\r\033[2K\ninterrupted\n")
			quit(130)
		}
		if askYesNo("\r\033[2K\ninterrupted — delete partial mission dirs? (y/n): ") {
			for _, d := range newDirs {
				os.RemoveAll(d)
				fmt.Printf("removed: %s\n", d)
			}
		}
		quit(130)
	}()
	return func() {
		<-ended
		signal.Stop(sigCh)
	}
}
