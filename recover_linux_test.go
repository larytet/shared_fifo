package sharedfifo

import (
	"bytes"
	"encoding/binary"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"
)

const grace = 5 * time.Millisecond

// startChild runs this test binary in another role, see TestMain.
func startChild(t *testing.T, role, path string, id int) *exec.Cmd {
	t.Helper()
	command := exec.Command(os.Args[0])
	command.Env = append(os.Environ(), envRole+"="+role, envPath+"="+path, envID+"="+strconv.Itoa(id), envCount+"=1000000000")
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	return command
}

// crash runs a writer process that dies in the middle of Publish.
func crash(t *testing.T, role, path string) {
	t.Helper()
	command := startChild(t, role, path, 0)
	command.Wait()
	if status := command.ProcessState.String(); status != "signal: killed" {
		t.Fatalf("child: %s", status)
	}
}

func init() {
	kill := func() error {
		process, err := os.FindProcess(os.Getpid())
		if err != nil {
			return err
		}
		process.Kill()
		select {}
	}
	childRoles["die-filling"] = func(path string) error {
		writer, err := OpenWriter(path)
		if err != nil {
			return err
		}
		writer.fill(writer.claim(), []byte("half"))
		return kill()
	}
	childRoles["die-before-mark"] = func(path string) error {
		writer, err := OpenWriter(path)
		if err != nil {
			return err
		}
		writer.file.tail.Add(1)
		return kill()
	}
}

func TestRecoverDeadOwner(t *testing.T) {
	path, writer, reader := newFIFO(t, 8, 16)
	publish(t, writer, "0")
	crash(t, "die-filling", path)
	publish(t, writer, "2")
	expect(t, reader, OK, "0")
	expect(t, reader, Allocated, "")

	if count := writer.Recover(time.Hour); count != 1 { // no reason to use the grace period
		t.Fatalf("recovered %d, want 1", count)
	}
	expect(t, reader, OK, "2")
	expect(t, reader, Empty, "")
	if reader.Abandoned() != 1 || reader.Lost() != 0 {
		t.Fatalf("abandoned %d, lost %d", reader.Abandoned(), reader.Lost())
	}
	if count := writer.Recover(grace); count != 0 {
		t.Fatalf("recovered %d the second time", count)
	}
}

func TestRecoverDeadBeforeMark(t *testing.T) {
	path, writer, reader := newFIFO(t, 8, 16)
	crash(t, "die-before-mark", path)
	publish(t, writer, "1")
	expect(t, reader, Empty, "")
	if count := writer.Recover(grace); count != 1 {
		t.Fatalf("recovered %d, want 1", count)
	}
	expect(t, reader, OK, "1")
}

// A stuck writer can wake up, its slot must not go to anybody else.
func TestRecoverLeavesLiveWritersAlone(t *testing.T) {
	path, writer, reader := newFIFO(t, 8, 16)
	other, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	theirs, mine := other.claim(), writer.claim()
	if count := writer.Recover(grace) + other.Recover(grace); count != 0 {
		t.Fatalf("recovered %d slots of live writers", count)
	}
	other.fill(theirs, []byte("theirs"))
	other.commit(theirs)
	writer.fill(mine, []byte("mine"))
	writer.commit(mine)
	expect(t, reader, OK, "theirs")
	expect(t, reader, OK, "mine")
}

// Recovery took a slow writer for a dead one, before the writer marked the slot.
func TestSlowWriterTakesAnotherPosition(t *testing.T) {
	path, writer, reader := newFIFO(t, 8, 16)
	other, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	position := writer.file.tail.Add(1) - 1
	if count := other.Recover(0); count != 1 {
		t.Fatalf("recovered %d, want 1", count)
	}
	if writer.mark(position) {
		t.Fatal("marked a position that was given up")
	}
	publish(t, writer, "again")
	expect(t, reader, OK, "again")
}

// Impatient recovery races with writers that are about to mark their slots. Each
// position must go either to a message or to recovery, never to both.
func TestRecoveryRacesWithMark(t *testing.T) {
	path, writer, _ := newFIFO(t, 4, 16)
	const publishers, count = 3, 100_000
	stop, recovered := make(chan struct{}), make(chan uint64)
	const supervisors = 2
	for i := 0; i < supervisors; i++ {
		other, err := OpenWriter(path)
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		go func() {
			total := uint64(0)
			for {
				select {
				case <-stop:
					recovered <- total
					return
				default:
					total += uint64(other.recoverOnce(0))
				}
			}
		}()
	}
	var group sync.WaitGroup
	for i := 0; i < publishers; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for j := 0; j < count; j++ {
				writer.Publish([]byte("x"))
			}
		}()
	}
	group.Wait()
	close(stop)
	total := uint64(0)
	for i := 0; i < supervisors; i++ {
		total += <-recovered
	}
	t.Logf("%d messages, %d positions given up", publishers*count, total)
	if publishers*count+total != writer.Tail() {
		t.Fatalf("%d messages + %d given up is not %d", publishers*count, total, writer.Tail())
	}
}

// Nobody calls Recover, the writers have to get over it themselves.
func TestPublishGetsPastDeadWriter(t *testing.T) {
	for _, role := range []string{"die-filling", "die-before-mark"} {
		t.Run(role, func(t *testing.T) {
			path, writer, _ := newFIFO(t, 4, 16)
			crash(t, role, path)
			done := make(chan struct{})
			go func() {
				defer close(done)
				for i := 0; i < 20; i++ {
					writer.Publish([]byte("x"))
				}
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("writer is stuck")
			}
		})
	}
}

// The next writer gets the number of the dead one, and with it the hole.
func TestNewWriterCleansUpAfterItsNumber(t *testing.T) {
	path, writer, reader := newFIFO(t, 8, 16)
	crash(t, "die-filling", path)
	publish(t, writer, "1")
	expect(t, reader, Allocated, "")
	next, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	expect(t, reader, OK, "1")
}

// Writers are killed at random moments while others write. Nothing may get
// corrupt, and nobody may get stuck.
func TestKillWriters(t *testing.T) {
	const survivors, victims, count = 2, 60, 150_000
	for _, capacity := range []int{16, 1 << 12} {
		t.Run(strconv.Itoa(capacity), func(t *testing.T) {
			t.Parallel()
			path, supervisor, reader := newFIFO(t, capacity, stressMessage)
			stop, supervised := make(chan struct{}), make(chan int)
			go func() {
				total := 0
				for {
					select {
					case <-stop:
						supervised <- total + supervisor.Recover(grace)
						return
					case <-time.After(time.Millisecond):
						total += supervisor.Recover(grace)
					}
				}
			}()

			finished := make(chan struct{}) // no more messages after this
			result := make(chan string, 1)
			go func() {
				buffer, want := make([]byte, stressMessage), make([]byte, stressMessage)
				last := map[uint64]uint64{}
				received := uint64(0)
				for {
					message, status := reader.Read(buffer)
					if status == Empty || status == Allocated {
						select {
						case <-finished:
							if reader.Position() == reader.Tail() {
								if received+reader.Lost()+reader.Abandoned() != reader.Tail() {
									result <- "the numbers do not add up"
								}
								t.Logf("received %d, lost %d, abandoned %d", received, reader.Lost(), reader.Abandoned())
								result <- ""
								return
							}
							result <- "stuck at " + strconv.FormatUint(reader.Position(), 10) + ": " + status.String()
							return
						default:
						}
						continue
					}
					if status == Lapped {
						continue
					}
					received++
					if len(message) < 16 {
						result <- "short message"
						return
					}
					writer, sequence := binary.LittleEndian.Uint64(message), binary.LittleEndian.Uint64(message[8:])
					if !bytes.Equal(message, stressFill(want, writer, sequence)) {
						result <- "corrupt message"
						return
					}
					if sequence <= last[writer] {
						result <- "out of order"
						return
					}
					last[writer] = sequence
				}
			}()

			var group sync.WaitGroup
			for i := 0; i < survivors; i++ {
				group.Add(1)
				go func() {
					defer group.Done()
					if err := stressWriter(path, uint64(i), count); err != nil {
						t.Error(err)
					}
				}()
			}
			for i := 0; i < victims; i++ {
				victim := startChild(t, "writer", path, survivors+i)
				time.Sleep(time.Duration(10+i%7) * time.Millisecond)
				victim.Process.Kill()
				victim.Wait()
			}
			alive := make(chan struct{})
			go func() { group.Wait(); close(alive) }()
			select {
			case <-alive:
			case <-time.After(30 * time.Second):
				t.Fatal("writers are stuck")
			}
			close(stop)
			t.Logf("the supervisor gave up %d positions", <-supervised)
			close(finished)
			if problem := <-result; problem != "" {
				t.Fatal(problem)
			}
		})
	}
}
