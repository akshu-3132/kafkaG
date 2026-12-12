package broker

import (
	"encoding/binary"
	"fmt"
	"kafkaG/internal/protocol"
	"net"
)

const (
	APIKeyProduce uint16 = 1
)

func (s *Server) handleRequest(conn net.Conn) error {
	defer conn.Close()
	var header [4]byte

	for {
		buffer, err := protocol.Read(conn, header[:], s.BufferPool)
		if err != nil || buffer == nil {
			return fmt.Errorf("error reading: %w", err)
		}

		if len(buffer) < 2 {
			s.BufferPool.ReturnBuffer(buffer) // Return buffer before exiting
			return fmt.Errorf("packet too short")
		}

		apiKey := binary.BigEndian.Uint16(buffer[0:2])
		if apiKey == APIKeyProduce {
			offset, err := s.produceReuqestHandler(buffer)
			s.BufferPool.ReturnBuffer(buffer) // Return buffer immediately after handler finishes!

			if err != nil {
				if _, writeErr := fmt.Fprintf(conn, "\x01ERROR PRODUCE REQUEST: %s\n", err.Error()); writeErr != nil {
					return writeErr
				}
				continue
			}

			var buf [9]byte
			buf[0] = 0
			binary.BigEndian.PutUint64(buf[1:9], uint64(offset))
			if _, writeErr := conn.Write(buf[:]); writeErr != nil {
				return writeErr // Only exit loop if writing to socket failed!
			}
		} else {
			s.BufferPool.ReturnBuffer(buffer)
		}
	}
}
