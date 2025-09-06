package grpcjson

import (
    "encoding/json"
    "google.golang.org/grpc/encoding"
)

const Name = "json"

type Codec struct{}

func (Codec) Name() string { return Name }
func (Codec) Marshal(v interface{}) ([]byte, error) { return json.Marshal(v) }
func (Codec) Unmarshal(b []byte, v interface{}) error { return json.Unmarshal(b, v) }

func init() {
    encoding.RegisterCodec(Codec{})
}
