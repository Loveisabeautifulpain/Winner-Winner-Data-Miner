package collector

import (
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/pubg"
)

// ResultsFile is what Run needs of an open results.jsonl. *os.File is one.
type ResultsFile interface {
	io.WriteCloser
	Sync() error
	Truncate(size int64) error
}

func createResults(path string) (ResultsFile, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err // not a nil *os.File in a non-nil interface
	}
	return file, nil
}

// resultLog appends result lines to results.jsonl.
type resultLog struct {
	file   ResultsFile
	size   int64 // of the lines known to be saved
	broken bool  // a line failed; nothing may be added after it
}

// add writes and syncs one line. If that fails, it cuts the file back to the
// lines saved before, so that the file agrees with the summary.
func (l *resultLog) add(r pubg.Result) error {
	line, err := json.Marshal(r)
	if err == nil {
		line = append(line, '\n')
		_, err = l.file.Write(line)
	}
	if err == nil {
		err = l.file.Sync()
	}
	if err != nil {
		l.broken = true
		return errors.Join(err, l.file.Truncate(l.size))
	}
	l.size += int64(len(line))
	return nil
}
