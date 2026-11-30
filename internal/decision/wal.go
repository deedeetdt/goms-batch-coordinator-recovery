package decision

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
)

// Each complete record is eight hexadecimal CRC32 digits, a space, one
// JSON command, and a newline. JSON escapes literal newlines in strings.
func appendWAL(f *os.File, c Command) error {
	body, err := json.Marshal(c)
	if err != nil {
		return err
	}
	record := fmt.Appendf(nil, "%08x ", crc32.ChecksumIEEE(body))
	record = append(record, body...)
	record = append(record, '\n')
	if _, err := f.Write(record); err != nil {
		return err
	}
	return f.Sync()
}

func (s *Store) openWAL(dir string) (err error) {
	if dir == "" {
		return errors.New("WAL directory required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "decisions.wal"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("acquire exclusive WAL lock: %w", err)
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	if err := errors.Join(d.Sync(), d.Close()); err != nil {
		return err
	}
	r := bufio.NewReader(f)
	var offset int64
	for {
		line, err := r.ReadBytes('\n')
		if err == io.EOF {
			// A process may die in its final append. Only an unterminated
			// suffix can be discarded. An intact line with a bad CRC is fatal.
			if len(line) > 0 {
				if err := f.Truncate(offset); err != nil {
					return err
				}
				if err := f.Sync(); err != nil {
					return err
				}
			}
			break
		}
		if err != nil {
			return err
		}
		if err := s.replayRecord(line); err != nil {
			return fmt.Errorf("WAL record at byte %d: %w", offset, err)
		}
		offset += int64(len(line))
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	s.wal = f
	return nil
}

func (s *Store) replayRecord(line []byte) error {
	if len(line) < 11 || line[8] != ' ' {
		return errors.New("invalid record header")
	}
	expected, err := strconv.ParseUint(string(line[:8]), 16, 32)
	body := line[9 : len(line)-1]
	if err != nil || uint32(expected) != crc32.ChecksumIEEE(body) {
		return errors.New("checksum mismatch")
	}
	var c Command
	if err := json.Unmarshal(body, &c); err != nil {
		return err
	}
	next, changed, err := transition(s.state, c, false)
	if err != nil {
		return err
	}
	if !changed {
		return errors.New("unexpected redundant decision")
	}
	s.state = next
	return nil
}
