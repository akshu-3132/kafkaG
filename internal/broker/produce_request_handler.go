package broker

func (s *Server) produceReuqestHandler(buffer []byte) (int64, error) {
	return s.segmentManager.WriteRecord(buffer)
}
