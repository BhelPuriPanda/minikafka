# MiniKafka wire protocol

All integers are big-endian. TCP is a byte stream with no message boundaries,
so every message is wrapped in a frame.

## Frame

    +-----------+---------+------------+-----------------+
    | len  u32  | api u8  | corrID u32 | payload         |
    +-----------+---------+------------+-----------------+
      4 bytes     1 byte     4 bytes      len - 5 bytes

- `len` counts the bytes AFTER the len field: api (1) + corrID (4) + payload.
- Minimum legal `len` is 5 (empty payload). Maximum is `MaxFrameSize` (16 MiB).
- `api` says which request this is (Produce, Fetch, ...). A response echoes the request's api.
- `corrID` is picked by the client and echoed back so it can match responses to requests.

## Worked example

Frame with api=2, corrID=0x01020304, payload=AA BB:

    00 00 00 07  02  01 02 03 04  AA BB
    ^len=7       ^api ^corrID      ^payload

    ProduceRequest : topic str | partition i32 | count u32 | count x ( key bytes | value bytes )
    ProduceResponse: err u16   | partition i32 | baseOffset u64

    str   = u16 length + bytes
    bytes = u32 length + bytes

    FetchRequest : topic str | partition i32 | offset u64 | maxBytes u32
    FetchResponse: err u16 | highWatermark u64 | count u32 | count x ( offset u64 | timestamp i64 | key bytes | value bytes )