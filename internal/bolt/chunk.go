package bolt

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
)

// maxChunk is the largest payload one chunk header can describe.
const maxChunk = 65535

// maxMessage caps a reassembled message. Without it a peer can make the
// server allocate without bound by never sending the terminating 0x0000.
const maxMessage = 1 << 20

// readMessage reassembles chunks into one PackStream payload.
//
// A message that is only the terminator is a NOOP: drivers send `00 00` as
// a keep-alive from Bolt 4.1 on. It carries no payload, so it is skipped
// here rather than handed up as an empty message the decoder would reject —
// which would take the whole session into FAILURE on an idle connection.
func readMessage(r *bufio.Reader) ([]byte, error) {
	var buf []byte
	empty := true
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return nil, err
		}
		n := int(binary.BigEndian.Uint16(hdr[:]))
		if n == 0 {
			if empty {
				continue // NOOP: keep waiting for a real message
			}
			return buf, nil // end-of-message marker
		}
		empty = false
		if len(buf)+n > maxMessage {
			return nil, fmt.Errorf("bolt: message exceeds %d bytes", maxMessage)
		}
		chunk := make([]byte, n)
		if _, err := io.ReadFull(r, chunk); err != nil {
			return nil, err
		}
		buf = append(buf, chunk...)
	}
}

// writeMessage splits payload into chunks and terminates the message.
func writeMessage(w *bufio.Writer, payload []byte) error {
	for len(payload) > 0 {
		n := len(payload)
		if n > maxChunk {
			n = maxChunk
		}
		var hdr [2]byte
		binary.BigEndian.PutUint16(hdr[:], uint16(n))
		if _, err := w.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := w.Write(payload[:n]); err != nil {
			return err
		}
		payload = payload[n:]
	}
	_, err := w.Write([]byte{0, 0})
	return err
}
