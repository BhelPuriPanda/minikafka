package protocol

// API numbers: the `api` byte of a frame.
const (
	APIProduce uint8 = 1
	APIFetch   uint8 = 2
)

// Error codes carried inside response payloads.
const (
	ErrNone             uint16 = 0
	ErrUnknownTopic     uint16 = 1
	ErrUnknownPartition uint16 = 2
	ErrOffsetOutOfRange uint16 = 3
	ErrCorruptRequest   uint16 = 4
)
