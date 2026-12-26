package dirsync

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/store"
)

const crashExitCode = 42

// TestSyncProcess is not a test: TestCrashAtEveryStep runs it in processes of their own. It syncs
// once and ends the process before the given step.
func TestSyncProcess(t *testing.T) {
	dir := os.Getenv("HOLLOW_TEST_SYNC_DIR")
	if dir == "" {
		t.Skip("only runs as a child process")
	}
	left, err := strconv.Atoi(os.Getenv("HOLLOW_TEST_SYNC_STEPS"))
	if err != nil {
		t.Fatal(err)
	}
	stepHook = func() {
		_, file, line, _ := runtime.Caller(2)
		fmt.Printf("%s:%d\n", filepath.Base(file), line)
		if left--; left < 0 {
			os.Exit(crashExitCode)
		}
	}
	m := crashTestManager(t, os.Getenv("HOLLOW_TEST_SYNC_ID"), dir, os.Getenv("HOLLOW_TEST_SYNC_DATA"), os.Getenv("HOLLOW_TEST_SYNC_CLOUD"))
	if _, err := m.SyncOnce(context.Background(), SyncOptions{}); err != nil {
		t.Fatal(err)
	}
}

func crashTestManager(t *testing.T, id, dir, data, cloud string) *Manager {
	t.Helper()
	backend, err := store.NewLocalDir(cloud, 0)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig(data, [32]byte{1})
	cfg.DeviceID = id
	cfg.placeBatchBytes = 60_000 // several batches in most passes
	m, err := NewManager(cfg, backend, bidi(dir))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// What somebody has moved to an excluded place goes there. Whenever the process dies meanwhile, it is not
// taken for deleted afterwards.
func TestCrashWhileFilesLeave(t *testing.T) {
	for _, arriving := range []bool{false, true} { // whether b gets the rule together with the move
		for _, own := range []bool{false, true} { // whether b has something of its own there
			t.Run(fmt.Sprintf("arriving=%v own=%v", arriving, own), func(t *testing.T) {
				t.Parallel()
				if arriving && own {
					t.Skip("it would be synced until the rule arrives")
				}
				died := 0
				for steps := 0; ; steps++ {
					cloud := t.TempDir()
					dirs, datas := [2]string{t.TempDir(), t.TempDir()}, [2]string{t.TempDir(), t.TempDir()}
					sync := func(i int) {
						t.Helper()
						m := crashTestManager(t, string(rune('a'+i)), dirs[i], datas[i], cloud)
						defer m.Close()
						if _, err := m.SyncOnce(t.Context(), SyncOptions{}); err != nil {
							t.Fatal(err)
						}
					}
					put := func(i int, rel, data string) { mustWriteFile(t, filepath.Join(dirs[i], rel), []byte(data)) }
					for _, rel := range []string{"q/1", "q/sub/2", "q/sub/deep/3", "top"} {
						put(0, rel, rel)
					}
					sync(0)
					sync(1)
					if err := os.Rename(filepath.Join(dirs[0], "q"), filepath.Join(dirs[0], "x")); err != nil {
						t.Fatal(err)
					}
					sync(0)
					want := []string{"top=top", "x/", "x/1=q/1", "x/sub/", "x/sub/2=q/sub/2", "x/sub/deep/", "x/sub/deep/3=q/sub/deep/3"}
					if arriving {
						put(0, ".hollowignore", "x\n")
						sync(0)
					} else {
						put(1, ".hollowignore", "x\n")
						put(1, "q/1", "changed")
						want[2] = "x/1=changed"
					}
					if own {
						put(1, "x/own", "own")
						want = slices.Insert(want, 3, "x/own=own")
					}

					cmd := exec.Command(os.Args[0], "-test.run=^TestSyncProcess$")
					cmd.Env = append(os.Environ(), "HOLLOW_TEST_SYNC_DIR="+dirs[1], "HOLLOW_TEST_SYNC_DATA="+datas[1], "HOLLOW_TEST_SYNC_ID=b",
						"HOLLOW_TEST_SYNC_CLOUD="+cloud, fmt.Sprintf("HOLLOW_TEST_SYNC_STEPS=%d", steps))
					out, err := cmd.CombinedOutput()
					alive := err == nil
					if cmd.ProcessState.ExitCode() == crashExitCode {
						died++
					} else if err != nil {
						t.Fatalf("%v\n%s", err, out)
					}
					for range 2 {
						sync(1)
						sync(0)
					}
					if got := filesIn(t, dirs[1]); !slices.Equal(got, want) {
						t.Errorf("dead before step %d: b has\n %v, not\n %v", steps, got, want)
					}
					m := crashTestManager(t, "c", t.TempDir(), t.TempDir(), cloud)
					if _, err := m.eng.Pull(t.Context()); err != nil {
						t.Fatal(err)
					}
					for _, rel := range []string{"x/1", "x/sub/2", "x/sub/deep/3", "top"} {
						if m.eng.Project().ByPath["/s/"+rel] == nil {
							t.Errorf("dead before step %d: %s is not in the vault anymore", steps, rel)
						}
					}
					m.Close()
					if t.Failed() {
						return
					}
					if alive {
						break
					}
				}
				if died < 5 {
					t.Errorf("it died only %d times", died)
				}
			})
		}
	}
}

// Two devices change their own halves of a folder. One of them dies in the middle of passes, at a
// step that moves on through the whole pass, and must neither lose nor undo anything.
func TestCrashAtEveryStep(t *testing.T) {
	seeds, rounds := 12, 12
	if testing.Short() {
		seeds = 3
	}
	first := uint64(1)
	if s := os.Getenv("HOLLOW_TEST_SEEDS"); s != "" { // "<first> <count> <rounds>"
		if _, err := fmt.Sscan(s, &first, &seeds, &rounds); err != nil {
			t.Fatal(err)
		}
	}
	for seed := first; seed < first+uint64(seeds); seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 11))
			cloud := t.TempDir()
			var dirs, datas [2]string
			var ms [2]*treeModel
			var events history
			for i, id := range []string{"a", "b"} {
				dirs[i], datas[i] = filepath.Join(openAfter(t, t.TempDir()), id), t.TempDir()
				if err := os.Mkdir(dirs[i], 0o755); err != nil {
					t.Fatal(err)
				}
				ms[i] = &treeModel{r: r, root: dirs[i], own: "from-" + id, files: make(map[string]string), n: i * 1_000_000, log: &events}
			}
			defer func() {
				if t.Failed() {
					t.Logf("history:\n  %s", strings.Join(events, "\n  "))
				}
			}()
			sync := func(i int) {
				t.Helper()
				m := crashTestManager(t, ms[i].own[5:], dirs[i], datas[i], cloud)
				defer m.Close()
				if _, err := m.SyncOnce(context.Background(), SyncOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			check := func() {
				t.Helper()
				if foreign, _ := foreignOps(t, cloud); len(foreign) > 0 {
					t.Fatalf("changes nobody made:\n  %s", strings.Join(foreign, "\n  "))
				}
			}
			change := func(i, n int) {
				for range n {
					ms[i].step(t)
				}
			}
			change(0, 25)
			change(1, 5)
			sync(0)
			sync(1)
			for range rounds {
				change(0, r.IntN(10))
				if r.IntN(5) > 0 {
					sync(0)
					events.add("a synced")
				}
				change(1, r.IntN(3))
				steps := r.IntN(12)
				if r.IntN(3) == 0 {
					steps = r.IntN(60)
				}
				if os.Getenv("HOLLOW_TEST_NO_CRASH") != "" {
					steps = 1 << 30
				}
				cmd := exec.Command(os.Args[0], "-test.run=^TestSyncProcess$")
				cmd.Env = append(os.Environ(), "HOLLOW_TEST_SYNC_DIR="+dirs[1], "HOLLOW_TEST_SYNC_DATA="+datas[1], "HOLLOW_TEST_SYNC_ID=b",
					"HOLLOW_TEST_SYNC_CLOUD="+cloud, fmt.Sprintf("HOLLOW_TEST_SYNC_STEPS=%d", steps))
				out, err := cmd.CombinedOutput()
				if cmd.ProcessState.ExitCode() == crashExitCode {
					events.add("b died before step %d: %s", steps, strings.Join(strings.Fields(string(out)), " "))
				} else if err != nil {
					t.Fatalf("%v\n%s", err, out)
				} else {
					events.add("b synced, less than %d steps", steps)
				}
				check()
			}
			for range 2 {
				sync(1)
				check()
				sync(0)
				check()
			}
			want := maps.Clone(ms[0].files)
			maps.Copy(want, ms[1].files)
			for i := range dirs {
				got, err := readTree(dirs[i])
				if err != nil {
					t.Fatal(err)
				}
				if diff := treeDiff(got, want); diff != "" {
					t.Errorf("%s:\n%s", ms[i].own[5:], diff)
				}
				if left, _ := os.ReadDir(filepath.Join(dirs[i], stagingDirName)); len(left) > 0 {
					t.Errorf("%s: left in the staging directory: %v", ms[i].own[5:], slices.Collect(func(yield func(string) bool) {
						for _, e := range left {
							if !yield(e.Name()) {
								return
							}
						}
					}))
				}
			}
		})
	}
}
