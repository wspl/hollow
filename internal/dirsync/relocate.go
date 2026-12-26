package dirsync

import (
	"path"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// relocation turns the tree of the baseline into that of the vault, as far as renames and deletions
// can. It is carried out in this order: leaves (files and symlinks) are taken away to the staging
// directory, stale ones deleted, and the same done to directories, deepest first. All of that uses
// the paths of the baseline. After it, every path something moves to is free, unless the user has
// put something there in the meantime. Then directories are put in place, shallowest first, missing
// ones created, and leaves put in place.
type relocation struct {
	leaves      []relocated
	staleLeaves []string
	dirs        []relocated     // deepest first; those without To are stale
	kept        map[string]bool // paths of the vault's directories that exist when this is done
}

type relocated struct {
	From string `json:"from"`
	To   string `json:"to"`
	Else string `json:"else"` // where it is carried by its parent directories if it is not taken
}

const nowhere = "\x00" // the end of what is in a stale directory

// planRelocation compares the trees by object. at holds the path of every object in the vault.
func planRelocation(baseline map[string]*BaselineEntry, remote map[string]*hsync.ProjectedEntry, at map[string]string) *relocation {
	// Which baseline entry goes to which path? Merged directories have several candidates.
	owner := make(map[string]string)
	for rel, b := range baseline {
		if b.IsConflict {
			continue
		}
		to := ""
		for _, id := range b.AllObjIDs() {
			if at[id] == rel && b.Kind != meta.KindDir { // one of them has moved away, but the file is still here
				to = rel
				break
			}
			if to == "" {
				to = at[id]
			}
		}
		if to == "" || remote[to].Kind != b.Kind {
			continue
		}
		if cur, ok := owner[to]; !ok || cur != to && (rel == to || pathDepth(rel) < pathDepth(cur) || pathDepth(rel) == pathDepth(cur) && rel < cur) {
			owner[to] = rel
		}
	}
	target := make(map[string]string) // by baseline path, only if it differs
	stays := make(map[string]bool)
	for to, rel := range owner {
		if to == rel {
			stays[rel] = true
		} else {
			target[rel] = to
		}
	}
	targetOf := func(rel string) string {
		if stays[rel] {
			return rel
		}
		return target[rel]
	}

	var dirs []string
	for rel, b := range baseline {
		if b.Kind == meta.KindDir {
			dirs = append(dirs, rel)
		}
	}
	sortPathsShallowFirst(dirs)

	// Where does each directory end up? One that would be in the way of another has to go, and what
	// is in it finds its own way, which can put more in motion.
	var end map[string]string
	var carried func(rel string) string
	carried = func(rel string) string {
		dir, base := path.Split(rel)
		if dir == "" {
			return rel
		}
		dir = dir[:len(dir)-1]
		to, ok := end[dir]
		if !ok {
			to = carried(dir)
		}
		if to == nowhere {
			return nowhere
		}
		if to == dir {
			return rel
		}
		return to + "/" + base
	}
	inTheWay := make(map[string]bool)
	r := &relocation{}
	for {
		end = make(map[string]string, len(dirs))
		r.dirs, r.kept = nil, make(map[string]bool, len(dirs))
		arrivals := make(map[string]bool)
		for _, d := range dirs {
			natural := carried(d)
			to := targetOf(d)
			if to == "" && natural != nowhere && !inTheWay[d] {
				if pe := remote[natural]; pe != nil && pe.Kind == meta.KindDir {
					to = natural // another object, but the directory will do
				}
			}
			switch to {
			case "":
				end[d] = nowhere
				r.dirs = append(r.dirs, relocated{From: d})
				continue
			case natural:
			default:
				r.dirs = append(r.dirs, moving(d, to, natural))
				arrivals[to] = true
			}
			end[d] = to
			r.kept[to] = true
		}
		again := false
		for _, d := range dirs {
			if targetOf(d) == "" && arrivals[end[d]] {
				inTheWay[d], again = true, true
			}
		}
		if !again {
			break
		}
	}
	for i, j := 0, len(r.dirs)-1; i < j; i, j = i+1, j-1 {
		r.dirs[i], r.dirs[j] = r.dirs[j], r.dirs[i]
	}

	arrivals := make(map[string]bool)
	var rest []string
	for rel, b := range baseline {
		if b.Kind == meta.KindDir {
			continue
		}
		if to := targetOf(rel); to == "" {
			rest = append(rest, rel)
		} else if natural := carried(rel); natural != to {
			r.leaves = append(r.leaves, moving(rel, to, natural))
			arrivals[to] = true
		}
	}
	for _, rel := range rest {
		natural := carried(rel)
		if pe := remote[natural]; pe == nil || pe.Kind != baseline[rel].Kind || arrivals[natural] {
			r.staleLeaves = append(r.staleLeaves, rel)
		}
	}
	return r
}

func moving(from, to, natural string) relocated {
	if natural == nowhere {
		natural = from
	}
	return relocated{From: from, To: to, Else: natural}
}
