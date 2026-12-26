package main

import (
	"fmt"
	"path/filepath"
	"strconv"
)

func runSyncAll(cfg Config, skipConf bool) bool {
	years := allYears(cfg)
	if len(years) == 0 {
		fmt.Println(dim("no missions found"))
		return true
	}
	ok := true
	for _, year := range years {
		fmt.Printf("%s\n\n", bold(strconv.Itoa(year)))
		if !runSync(cfg, year, skipConf) {
			ok = false
		}
		fmt.Println()
	}
	return ok
}

// runSync copies what the cold drives are missing of a year from the hot ones.
// It reports whether every mission it could see is now whole on every cold
// drive: one it had to leave out — unreadable, or not the same on two drives —
// does not stop the others, and fails the run.
func runSync(cfg Config, year int, skipConf bool) bool {
	hot, cold, ok := drivesToSync(cfg, year)
	if len(hot) == 0 || len(cold) == 0 {
		return false
	}
	sources, whole := hotSources(hot)
	jobs, conflicts, planned := planTransfers(cold, sources)
	ok = ok && whole && planned

	if len(jobs) == 0 {
		switch {
		case conflicts > 0:
			fmt.Printf("%s %d file(s) differ in size from the hot copy — run -check and -verify\n", red("ERROR"), conflicts)
			return false
		case !ok:
			fmt.Println(red("nothing to copy, but not everything could be compared — see above"))
			return false
		}
		fmt.Println(dim("all drives are in sync"))
		return true
	}

	for _, j := range jobs {
		fmt.Printf("sync: %s → %s\n", j.slug, bold(j.dstVol))
	}
	fmt.Printf("\n%d mission(s) to sync from %s\n", len(jobs), boldNames(hot))
	if !skipConf && !confirm() {
		exit(0, "aborted")
	}

	copied, drives, transferred := transfer(jobs)
	if !transferred {
		return false
	}
	fmt.Printf("\n%s %s synced to %d archive(s)\n", green("✓"), fmtSize(uint64(copied)/uint64(drives)), drives)
	if conflicts > 0 {
		fmt.Printf("%s %d file(s) differ in size from the hot copy and were left alone — run -check and -verify\n", red("ERROR"), conflicts)
		return false
	}
	if !ok {
		fmt.Println(red("not everything was synced — see above"))
	}
	return ok
}

// drivesToSync lists the mounted hot drives, and the mounted cold drives that
// are responsible for the year. If either is empty it has said why. ok is false
// if a mounted drive was left out because its year could not be listed.
func drivesToSync(cfg Config, year int) (hot, cold []yearDrive, ok bool) {
	ok = true
	for _, d := range cfg.Drives {
		if d.Role != "hot" && (d.Role != "cold" || !d.coversYear(year)) {
			continue
		}
		if !dirExists(d.basePath()) {
			fmt.Printf("%s %s %s\n", yellow("warning:"), bold(d.name()), dim("not mounted, skipping"))
			continue
		}
		y, err := scanYear(d, year)
		switch {
		case err != nil:
			notListed(y, err)
			ok = false
		case d.Role == "hot":
			hot = append(hot, y)
		default:
			cold = append(cold, y)
		}
	}
	switch {
	case len(hot) == 0 && ok:
		fmt.Println(red("no hot drives mounted"))
	case len(cold) == 0 && ok:
		fmt.Println(red("no cold drives mounted"))
	}
	return hot, cold, ok
}

// hotSources picks the copy each mission is synced from. One that is on several
// hot drives has to be the same on all of them, by name and size: if it is not,
// there is no telling which is right, and it is left out. ok is false if a
// mission was left out, or is itself missing files its manifest lists.
func hotSources(hot []yearDrive) (sources map[string]missionSource, ok bool) {
	sources = make(map[string]missionSource)
	conflicted := make(map[string]bool)
	ok = true
	for _, d := range hot {
		for slug := range d.missions {
			if conflicted[slug] {
				continue
			}
			dir := filepath.Join(d.yearDir, slug)
			files, size, ghosts, err := missionFiles(dir)
			if err != nil {
				fmt.Printf("%s scanning %s on %s: %v\n", red("ERROR"), slug, bold(d.name()), err)
				ok = false
				continue
			}
			if ghosts > 0 {
				fmt.Printf("%s %s on %s: %d file(s) in checksums.b3 missing from disk — cold drives will be incomplete\n",
					red("ERROR"), slug, bold(d.name()), ghosts)
				ok = false
			}
			first, seen := sources[slug]
			switch {
			case !seen:
				sources[slug] = missionSource{d.name(), d.basePath(), dir, files, size}
			case !missionManifestsMatch(first.files, files):
				fmt.Printf("%s %s differs between %s and %s — skipping\n",
					red("CONFLICT"), slug, bold(first.vol), bold(d.name()))
				delete(sources, slug)
				conflicted[slug] = true
				ok = false
			}
		}
	}
	return sources, ok
}

func buildSyncOps(files []fileEntry, srcDir, srcVol, dstDir string, bar *barTracker) []*op {
	var ops []*op
	for _, f := range files {
		src := filepath.Join(srcDir, f.rel)
		dst := filepath.Join(dstDir, f.rel)
		ops = append(ops, &op{src: src, dst: dst, srcVol: srcVol, do: prepJob(src, dst, f.rel, dstDir, bar)})
	}
	return ops
}
