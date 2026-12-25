//go:build linux || darwin

package sharedfifo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func newFIFO(t testing.TB, capacity, maxMessage int) (string, *Writer, *Reader) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fifo")
	if err := Create(path, capacity, maxMessage); err != nil {
		t.Fatal(err)
	}
	writer, err := OpenWriter(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	reader, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close() })
	return path, writer, reader
}

func publish(t testing.TB, writer *Writer, message string) {
	t.Helper()
	if _, err := writer.Publish([]byte(message)); err != nil {
		t.Fatal(err)
	}
}

func expect(t testing.TB, reader *Reader, wantStatus Status, wantMessage string) {
	t.Helper()
	message, status := reader.Read(nil)
	if status != wantStatus || string(message) != wantMessage {
		t.Fatalf("got %v %q, want %v %q", status, message, wantStatus, wantMessage)
	}
}

func TestMessageSizes(t *testing.T) {
	const maxMessage = 100
	_, writer, reader := newFIFO(t, 8, maxMessage)
	buffer := make([]byte, maxMessage)
	for size := 0; size <= maxMessage; size++ {
		want := bytes.Repeat([]byte{byte(size + 1)}, size)
		if _, err := writer.Publish(want); err != nil {
			t.Fatal(err)
		}
		if got, status := reader.Read(buffer); status != OK || !bytes.Equal(got, want) {
			t.Fatalf("size %d: got %v %v", size, status, got)
		}
	}
	expect(t, reader, Empty, "")
	if _, err := writer.Publish(make([]byte, maxMessage+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v, want ErrTooLarge", err)
	}
}

func TestReadersAreIndependent(t *testing.T) {
	path, writer, first := newFIFO(t, 8, 16)
	publish(t, writer, "a")
	publish(t, writer, "b")

	late, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer late.Close()
	expect(t, late, Empty, "")
	expect(t, first, OK, "a")
	late.Rewind()
	expect(t, late, OK, "a")
	expect(t, late, OK, "b")
	expect(t, first, OK, "b")
}

// Writer A claims a slot first and finishes last.
func TestReaderWaitsForReady(t *testing.T) {
	_, writer, reader := newFIFO(t, 8, 16)
	expect(t, reader, Empty, "")

	slotA := writer.claim()
	expect(t, reader, Allocated, "")
	publish(t, writer, "B")
	writer.fill(slotA, []byte("A"))
	expect(t, reader, Allocated, "")

	writer.commit(slotA)
	expect(t, reader, OK, "A")
	expect(t, reader, OK, "B")
	expect(t, reader, Empty, "")
}

func TestLappedReaderCountsLostMessages(t *testing.T) {
	const capacity, count = 8, 21
	_, writer, reader := newFIFO(t, capacity, 16)
	for i := 0; i < count; i++ {
		publish(t, writer, strconv.Itoa(i))
	}
	expect(t, reader, Lapped, "")
	if want := uint64(count - capacity/2); reader.Lost() != want {
		t.Fatalf("lost %d, want %d", reader.Lost(), want)
	}
	for i := count - capacity/2; i < count; i++ {
		expect(t, reader, OK, strconv.Itoa(i))
	}
	expect(t, reader, Empty, "")
}

// A new owner of the slot makes the old message unavailable at once, before the
// new one is ready.
func TestClaimInvalidatesOldMessage(t *testing.T) {
	_, writer, reader := newFIFO(t, 2, 16)
	publish(t, writer, "0")
	publish(t, writer, "1")
	writer.claim()
	expect(t, reader, Lapped, "")
}

func TestWriterWaitsForOwnerFromPreviousLap(t *testing.T) {
	_, writer, reader := newFIFO(t, 2, 16)
	slow := writer.claim()
	publish(t, writer, "1")
	done := make(chan struct{})
	go func() {
		writer.Publish([]byte("2")) // the slot of the slow writer
		close(done)
	}()
	for writer.Tail() != 3 {
		runtime.Gosched()
	}
	select {
	case <-done:
		t.Fatal("took a slot that another writer was still filling")
	case <-time.After(50 * time.Millisecond):
	}
	expect(t, reader, Allocated, "")
	writer.fill(slow, []byte("0"))
	writer.commit(slow)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("writer is stuck")
	}
	reader.Rewind()
	expect(t, reader, OK, "1")
	expect(t, reader, OK, "2")
}

func TestBadFiles(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, "fifo")
	for _, capacity := range []int{-1, 0, 1, 3, 100} {
		if Create(path, capacity, 16) == nil {
			t.Errorf("capacity %d accepted", capacity)
		}
	}
	if Create(path, 8, 0) == nil {
		t.Error("message size 0 accepted")
	}
	if err := Create(path, 8, 16); err != nil {
		t.Fatal(err)
	}
	if err := Create(path, 8, 16); !errors.Is(err, os.ErrExist) {
		t.Errorf("second Create: got %v, want ErrExist", err)
	}
	if entries, _ := os.ReadDir(folder); len(entries) != 1 {
		t.Errorf("temporary files left behind: %v", entries)
	}
	if _, err := OpenReader(filepath.Join(folder, "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("missing file: got %v", err)
	}
	if err := os.Truncate(path, 300); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWriter(path); !errors.Is(err, ErrNotFIFO) {
		t.Errorf("truncated file: got %v, want ErrNotFIFO", err)
	}
	if err := os.WriteFile(path, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenReader(path); !errors.Is(err, ErrNotFIFO) {
		t.Errorf("file of zeros: got %v, want ErrNotFIFO", err)
	}
}

// ---------- the stress test: real processes, every byte checked ----------

const (
	stressMessage = 200
	envRole       = "SHARED_FIFO_ROLE"
	envPath       = "SHARED_FIFO_PATH"
	envID         = "SHARED_FIFO_ID"
	envCount      = "SHARED_FIFO_COUNT"
	envTotal      = "SHARED_FIFO_TOTAL"
)

// childRoles are the other things a child process can do.
var childRoles = map[string]func(path string) error{}

// TestMain also runs the child processes of the stress test.
func TestMain(m *testing.M) {
	role := os.Getenv(envRole)
	if role == "" {
		os.Exit(m.Run())
	}
	number := func(name string) uint64 {
		value, err := strconv.ParseUint(os.Getenv(name), 10, 64)
		if err != nil {
			panic(err)
		}
		return value
	}
	var err error
	if run := childRoles[role]; run != nil {
		err = run(os.Getenv(envPath))
	} else if role == "writer" {
		err = stressWriter(os.Getenv(envPath), number(envID), number(envCount))
	} else {
		err = stressReader(os.Getenv(envPath), number(envTotal))
	}
	if err != nil {
		fmt.Println(role, "failed:", err)
		os.Exit(1)
	}
	os.Exit(0)
}

// The size of a message and all its words depend on the writer and the sequence.
func stressFill(buffer []byte, writer, sequence uint64) []byte {
	message := buffer[:16+(sequence*8)%(stressMessage-16+8)]
	binary.LittleEndian.PutUint64(message[0:], writer)
	binary.LittleEndian.PutUint64(message[8:], sequence)
	for i := 16; i < len(message); i += 8 {
		binary.LittleEndian.PutUint64(message[i:], (writer<<40+sequence)*uint64(i+1))
	}
	return message
}

func stressWriter(path string, id, count uint64) error {
	writer, err := OpenWriter(path)
	if err != nil {
		return err
	}
	buffer := make([]byte, stressMessage)
	for sequence := uint64(1); sequence <= count; sequence++ {
		if _, err := writer.Publish(stressFill(buffer, id, sequence)); err != nil {
			return err
		}
	}
	return nil
}

func stressReader(path string, total uint64) error {
	reader, err := OpenReader(path)
	if err != nil {
		return err
	}
	fmt.Println("up") // the test starts the writers when all the readers are up
	buffer, want := make([]byte, stressMessage), make([]byte, stressMessage)
	last := map[uint64]uint64{}
	var received uint64
	deadline := time.Now().Add(time.Minute)
	for reader.Position() < total {
		message, status := reader.Read(buffer)
		if status == Empty || status == Allocated {
			runtime.Gosched()
			if time.Now().After(deadline) {
				return fmt.Errorf("stuck at %d of %d: %v", reader.Position(), total, status)
			}
			continue
		}
		if status == Lapped {
			continue
		}
		received++
		if len(message) < 16 {
			return fmt.Errorf("message of %d bytes", len(message))
		}
		writer, sequence := binary.LittleEndian.Uint64(message), binary.LittleEndian.Uint64(message[8:])
		if !bytes.Equal(message, stressFill(want, writer, sequence)) {
			return fmt.Errorf("corrupt message at %d", reader.Position()-1)
		}
		if sequence <= last[writer] {
			return fmt.Errorf("writer %d: message %d came after %d", writer, sequence, last[writer])
		}
		last[writer] = sequence
	}
	if received+reader.Lost()+reader.Abandoned() != total {
		return fmt.Errorf("received %d + lost %d is not %d", received, reader.Lost(), total)
	}
	fmt.Printf("received %d, lost %d\n", received, reader.Lost())
	return nil
}

func TestManyProcesses(t *testing.T) {
	const writers, readers = 3, 2
	for _, test := range []struct {
		capacity int
		count    uint64 // messages per writer
	}{
		{1 << 14, 500_000},
		{4, 200_000}, // a tiny ring: readers are lapped all the time, writers collide
	} {
		t.Run(fmt.Sprintf("capacity %d", test.capacity), func(t *testing.T) {
			path, _, _ := newFIFO(t, test.capacity, stressMessage)
			start := func(role string, id int, output *lineCounter) *exec.Cmd {
				command := exec.Command(os.Args[0])
				command.Env = append(os.Environ(),
					envRole+"="+role, envPath+"="+path, envID+"="+strconv.Itoa(id),
					envCount+"="+strconv.FormatUint(test.count, 10),
					envTotal+"="+strconv.FormatUint(test.count*writers, 10))
				command.Stdout, command.Stderr = output, output
				if err := command.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { command.Process.Kill() })
				return command
			}
			var commands []*exec.Cmd
			var outputs []*lineCounter
			for i := 0; i < readers+writers; i++ {
				outputs = append(outputs, &lineCounter{first: make(chan struct{})})
			}
			for i := 0; i < readers; i++ {
				commands = append(commands, start("reader", i, outputs[i]))
			}
			for i := 0; i < readers; i++ {
				select {
				case <-outputs[i].first:
				case <-time.After(20 * time.Second):
					t.Fatal("reader did not start")
				}
			}
			for i := 0; i < writers; i++ {
				commands = append(commands, start("writer", i, outputs[readers+i]))
			}
			for i, command := range commands {
				if err := command.Wait(); err != nil {
					t.Errorf("%v: %s", err, outputs[i].text.String())
				} else if i < readers {
					t.Logf("reader %d: %s", i, bytes.TrimPrefix(outputs[i].text.Bytes(), []byte("up\n")))
				}
			}
		})
	}
}

// lineCounter collects the output of a child and reports the first write.
type lineCounter struct {
	text  bytes.Buffer
	first chan struct{}
}

func (l *lineCounter) Write(data []byte) (int, error) {
	if l.text.Len() == 0 {
		close(l.first)
	}
	return l.text.Write(data)
}

// ---------- benchmarks ----------

func BenchmarkPublish(b *testing.B) {
	_, writer, _ := newFIFO(b, 1<<14, 256)
	message := make([]byte, 256)
	b.SetBytes(int64(len(message)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		writer.Publish(message)
	}
}

func BenchmarkPublishParallel(b *testing.B) {
	_, writer, _ := newFIFO(b, 1<<14, 256)
	b.SetBytes(256)
	b.RunParallel(func(loop *testing.PB) {
		message := make([]byte, 256)
		for loop.Next() {
			writer.Publish(message)
		}
	})
}

func BenchmarkPublishRead(b *testing.B) {
	_, writer, reader := newFIFO(b, 1<<14, 256)
	message, buffer := make([]byte, 256), make([]byte, 256)
	b.SetBytes(int64(len(message)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		writer.Publish(message)
		if _, status := reader.Read(buffer); status != OK {
			b.Fatal(status)
		}
	}
}
