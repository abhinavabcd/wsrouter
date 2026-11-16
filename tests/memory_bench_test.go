package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func BenchmarkDropFeedback(b *testing.B) {
	for _, extras := range []bool{false, true} {
		name := "canonical"
		if extras {
			name = "extra-fields"
		}
		b.Run(name, func(b *testing.B) {
			cl := client{send: make(chan outbound, 1), done: make(chan struct{})}
			stamp := int64(123)
			p := packet{Type: "text", Dest: "receiver", PacketID: "chosen", Timestamp: &stamp, Payload: strings.Repeat("x", 1024)}
			original, _ := json.Marshal(p)
			if extras {
				original = append(original[:len(original)-1], []byte(`,"metadata":{"n":9007199254740993,"text":"quoted\" value"}}`)...)
			}
			p.Src, p.SrcNodeID, p.XSrc = "sender", "sender", "account"
			b.ReportAllocs()
			for b.Loop() {
				cl.drop(p, original, "rate_limited")
				msg := <-cl.send
				cl.queuedBytes.Add(-int64(len(msg.data)))
			}
		})
	}
}
