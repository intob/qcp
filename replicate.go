package main

import (
	"fmt"
	"path/filepath"
	"strconv"
)

func runReplicateAll(cfg Config, skipConf bool) bool {
	years := allYears(cfg)
	if len(years) == 0 {
		fmt.Println(dim("no missions found"))
		return true
	}
	ok := true
	for _, year := range years {
		fmt.Printf("%s\n\n", bold(strconv.Itoa(year)))
		if !runReplicate(cfg, year, skipConf) {
			ok = false
		}
		fmt.Println()
	}
	return ok
}

func runReplicate(cfg Config, year int, skipConf bool) bool {
	// any mounted cold drive can be a source, whatever years it is scoped for
	var cold []yearDrive
	ok := true
	for _, d := range cfg.Drives {
		if d.Role != "cold" {
			continue
		}
		if !dirExists(d.basePath()) {
			if d.coversYear(year) {
				fmt.Printf("%s %s %s\n", yellow("warning:"), bold(d.name()), dim("not mounted, skipping"))
			}
			continue
		}
		y, err := scanYear(d, year)
		if err != nil {
			notListed(y, err)
			ok = false
			continue
		}
		cold = append(cold, y)
	}
	if len(cold) == 0 {
		if ok {
			fmt.Println(red("no cold drives mounted"))
		}
		return false
	}

	// destination drives: mounted cold drives scoped for this year
	var dsts []yearDrive
	for _, c := range cold {
		if c.coversYear(year) {
			dsts = append(dsts, c)
		}
	}
	if len(dsts) == 0 {
		fmt.Printf(dim("no cold drives are scoped for %d\n"), year)
		return ok
	}
	if len(dsts) == 1 {
		fmt.Println(dim("only one cold drive scoped for this year — nothing to replicate"))
		return ok
	}

	sources, whole := fullestSources(cold)
	jobs, conflicts, planned := planTransfers(dsts, sources)
	ok = ok && whole && planned

	if len(jobs) == 0 {
		switch {
		case conflicts > 0:
			fmt.Printf("%s %d file(s) differ in size between cold drives — run -check and -verify\n", red("ERROR"), conflicts)
			return false
		case !ok:
			fmt.Println(red("nothing to copy, but not everything could be compared — see above"))
			return false
		}
		fmt.Println(dim("cold drives are in sync"))
		return true
	}

	for _, j := range jobs {
		fmt.Printf("replicate: %s → %s\n", j.slug, bold(j.dstVol))
	}
	fmt.Printf("\n%d mission(s) to replicate\n", len(jobs))
	if !skipConf && !confirm() {
		exit(0, "aborted")
	}

	copied, drives, transferred := transfer(jobs)
	if !transferred {
		return false
	}
	fmt.Printf("\n%s %s replicated to %d cold drive(s)\n", green("✓"), fmtSize(uint64(copied)/uint64(drives)), drives)
	if conflicts > 0 {
		fmt.Printf("%s %d file(s) differ in size between cold drives and were left alone — run -check and -verify\n", red("ERROR"), conflicts)
		return false
	}
	if !ok {
		fmt.Println(red("not everything was replicated — see above"))
	}
	return ok
}

// fullestSources picks the copy each mission is replicated from: the cold drive
// holding the most of it wins.
//
// Taking the first drive that had it meant a mission could never be filled in
// *on* that drive — every other copy was diffed against it, so the one that
// came first in the config silently defined the mission and a drive that was
// absent during a -sync stayed short forever. Same rule and same reason as
// resolveSource on the pull side: a partially-synced drive must not be used as
// the source.
func fullestSources(cold []yearDrive) (sources map[string]missionSource, ok bool) {
	sources = make(map[string]missionSource)
	ok = true
	for _, d := range cold {
		for slug := range d.missions {
			dir := filepath.Join(d.yearDir, slug)
			files, size, ghosts, err := missionFiles(dir)
			if err != nil {
				fmt.Printf("%s scanning %s on %s: %v\n", red("ERROR"), slug, bold(d.name()), err)
				ok = false
				continue
			}
			if ghosts > 0 {
				fmt.Printf("%s %s on %s: %d file(s) in checksums.b3 missing from disk — replicated drives will be incomplete\n",
					red("ERROR"), slug, bold(d.name()), ghosts)
				ok = false
			}
			if best, seen := sources[slug]; seen && len(best.files) >= len(files) {
				continue
			}
			sources[slug] = missionSource{d.name(), d.basePath(), dir, files, size}
		}
	}
	return sources, ok
}
