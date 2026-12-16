package miniredis

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
)

func TestParseValidCommands(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  [][]byte
	}{
		{
			name:  "single bulk command",
			input: "*1\r\n$4\r\nPING\r\n",
			want:  [][]byte{[]byte("PING")},
		},
		{
			name:  "multi bulk command",
			input: "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n",
			want:  [][]byte{[]byte("SET"), []byte("key"), []byte("value")},
		},
		{
			name:  "binary safe payload with crlf and null byte",
			input: "*2\r\n$3\r\nSET\r\n$8\r\nhe\r\nll\x00o\r\n",
			want:  [][]byte{[]byte("SET"), []byte("he\r\nll\x00o")},
		},
		{
			name:  "empty bulk string and null bulk string",
			input: "*3\r\n$3\r\nCMD\r\n$0\r\n\r\n$-1\r\n",
			want:  [][]byte{[]byte("CMD"), []byte(""), nil},
		},
		{
			name:  "empty array",
			input: "*0\r\n",
			want:  [][]byte{},
		},
		{
			name:  "null array",
			input: "*-1\r\n",
			want:  nil,
		},
		{
			name:  "inline command",
			input: "SET foo bar\r\n",
			want:  [][]byte{[]byte("SET"), []byte("foo"), []byte("bar")},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse(strings.NewReader(tc.input))
			if err != nil {
				t.Fatalf("Parse(%q) unexpected error: %v", tc.input, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Parse(%q) = %#v, want %#v", tc.input, got, tc.want)
			}
		})
	}
}

func TestParseStreamingHalfAndStickyPackets(t *testing.T) {
	raw := "*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$4\r\nb\r\nc\r\n"

	t.Run("sticky packets in single stream", func(t *testing.T) {
		reader := bufio.NewReader(strings.NewReader(raw))

		cmd1, err := Parse(reader)
		if err != nil {
			t.Fatalf("first Parse error: %v", err)
		}
		if want := [][]byte{[]byte("PING")}; !reflect.DeepEqual(cmd1, want) {
			t.Fatalf("first cmd = %#v, want %#v", cmd1, want)
		}

		cmd2, err := Parse(reader)
		if err != nil {
			t.Fatalf("second Parse error: %v", err)
		}
		if want := [][]byte{[]byte("SET"), []byte("a"), []byte("b\r\nc")}; !reflect.DeepEqual(cmd2, want) {
			t.Fatalf("second cmd = %#v, want %#v", cmd2, want)
		}

		if _, err := Parse(reader); !errors.Is(err, io.EOF) {
			t.Fatalf("third Parse err = %v, want io.EOF", err)
		}
	})

	t.Run("half packet one byte per read", func(t *testing.T) {
		r := iotest.OneByteReader(bytes.NewBufferString(raw))

		cmd1, err := Parse(r)
		if err != nil {
			t.Fatalf("first Parse error: %v", err)
		}
		if want := [][]byte{[]byte("PING")}; !reflect.DeepEqual(cmd1, want) {
			t.Fatalf("first cmd = %#v, want %#v", cmd1, want)
		}

		cmd2, err := Parse(r)
		if err != nil {
			t.Fatalf("second Parse error: %v", err)
		}
		if want := [][]byte{[]byte("SET"), []byte("a"), []byte("b\r\nc")}; !reflect.DeepEqual(cmd2, want) {
			t.Fatalf("second cmd = %#v, want %#v", cmd2, want)
		}
	})
}

func TestParseErrorsAndBoundaries(t *testing.T) {
	t.Run("clean eof on empty reader", func(t *testing.T) {
		_, err := Parse(strings.NewReader(""))
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Parse(\"\") err = %v, want io.EOF", err)
		}
	})

	invalidInputs := []struct {
		name  string
		input string
	}{
		{name: "truncated header", input: "*1\r\n$5"},
		{name: "truncated bulk payload", input: "*1\r\n$5\r\nhel"},
		{name: "truncated bulk trailing crlf", input: "*1\r\n$5\r\nhello\r"},
		{name: "missing crlf after bulk payload", input: "*1\r\n$5\r\nhelloXX"},
		{name: "missing lf after cr", input: "*1\rX"},
		{name: "invalid array length", input: "*abc\r\n"},
		{name: "invalid bulk length", input: "*1\r\n$abc\r\n"},
		{name: "negative array length less than -1", input: "*-2\r\n"},
		{name: "negative bulk length less than -1", input: "*1\r\n$-2\r\n"},
		{name: "unsupported element type in array", input: "*1\r\n:123\r\n"},
		{name: "non-array resp prefix simple string", input: "+OK\r\n"},
		{name: "non-array resp prefix bulk string", input: "$3\r\nfoo\r\n"},
		{name: "whitespace only inline command", input: "   \r\n"},
	}

	for _, tc := range invalidInputs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(strings.NewReader(tc.input)); err == nil {
				t.Fatalf("Parse(%q) expected error, got nil", tc.input)
			}
		})
	}
}

func TestParseInlineAndHalfPacketEdgeCases(t *testing.T) {
	t.Run("inline command with extra spaces", func(t *testing.T) {
		got, err := Parse(strings.NewReader("SET  foo   bar\r\n"))
		if err != nil {
			t.Fatalf("Parse unexpected error: %v", err)
		}
		want := [][]byte{[]byte("SET"), []byte("foo"), []byte("bar")}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("Parse = %q, want %q", got, want)
		}
	})

	t.Run("leading crlf does not swallow next frame", func(t *testing.T) {
		got, err := Parse(strings.NewReader("\r\n*1\r\n$4\r\nPING\r\n"))
		want := [][]byte{[]byte("PING")}
		if err == nil && !reflect.DeepEqual(got, want) {
			t.Fatalf("Parse corrupted frame across CRLF: got %q, want error or %q", got, want)
		}
	})

	t.Run("truncated header returns ErrUnexpectedEOF instead of clean EOF", func(t *testing.T) {
		_, err := Parse(strings.NewReader("*1\r\n$5"))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("Parse err = %v, want io.ErrUnexpectedEOF", err)
		}
	})
}

func TestRespEncodeDecode(t *testing.T) {
	tests := []struct {
		name  string
		resp  *Resp
		want  string
		check func(*testing.T, *Resp)
	}{
		{
			name: "simple string",
			resp: &Resp{Type: RespSimpleString, Data: []byte("OK")},
			want: "+OK\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespSimpleString || string(got.Data) != "OK" {
					t.Fatalf("decoded = %#v, want simple string OK", got)
				}
			},
		},
		{
			name: "error",
			resp: &Resp{Type: RespError, Err: errors.New("ERR unknown")},
			want: "-ERR unknown\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespError || got.Err == nil || got.Err.Error() != "ERR unknown" {
					t.Fatalf("decoded = %#v, want error ERR unknown", got)
				}
			},
		},
		{
			name: "inferred error from Value",
			resp: &Resp{Value: errors.New("ERR inferred")},
			want: "-ERR inferred\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespError || got.Err == nil || got.Err.Error() != "ERR inferred" {
					t.Fatalf("decoded = %#v, want error ERR inferred", got)
				}
			},
		},
		{
			name: "integer",
			resp: &Resp{Type: RespInteger, Integer: -42},
			want: ":-42\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespInteger || got.Integer != -42 {
					t.Fatalf("decoded = %#v, want integer -42", got)
				}
			},
		},
		{
			name: "bulk string binary safe",
			resp: &Resp{Type: RespBulkString, Data: []byte("he\r\nll\x00o")},
			want: "$8\r\nhe\r\nll\x00o\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespBulkString || !bytes.Equal(got.Data, []byte("he\r\nll\x00o")) {
					t.Fatalf("decoded = %#v, want binary bulk string", got)
				}
			},
		},
		{
			name: "empty bulk string",
			resp: &Resp{Type: RespBulkString, Data: []byte{}},
			want: "$0\r\n\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespBulkString || got.Data == nil || len(got.Data) != 0 {
					t.Fatalf("decoded = %#v, want non-nil empty bulk string", got)
				}
			},
		},
		{
			name: "null bulk string",
			resp: nil,
			want: "$-1\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespBulkString || got.Data != nil {
					t.Fatalf("decoded = %#v, want null bulk string", got)
				}
			},
		},
		{
			name: "array",
			resp: &Resp{Type: RespArray, Array: []*Resp{
				{Type: RespBulkString, Data: []byte("SET")},
				{Type: RespBulkString, Data: []byte("key")},
				{Type: RespInteger, Integer: 7},
			}},
			want: "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n:7\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespArray || len(got.Array) != 3 {
					t.Fatalf("decoded = %#v, want 3-element array", got)
				}
				if got.Array[0].Type != RespBulkString || string(got.Array[0].Data) != "SET" {
					t.Fatalf("elem[0] = %#v, want SET", got.Array[0])
				}
				if got.Array[1].Type != RespBulkString || string(got.Array[1].Data) != "key" {
					t.Fatalf("elem[1] = %#v, want key", got.Array[1])
				}
				if got.Array[2].Type != RespInteger || got.Array[2].Integer != 7 {
					t.Fatalf("elem[2] = %#v, want :7", got.Array[2])
				}
			},
		},
		{
			name: "empty array",
			resp: &Resp{Type: RespArray, Array: []*Resp{}},
			want: "*0\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespArray || got.Array == nil || len(got.Array) != 0 {
					t.Fatalf("decoded = %#v, want non-nil empty array", got)
				}
			},
		},
		{
			name: "null array",
			resp: &Resp{Type: RespArray, Array: nil},
			want: "*-1\r\n",
			check: func(t *testing.T, got *Resp) {
				if got.Type != RespArray || got.Array != nil {
					t.Fatalf("decoded = %#v, want null array", got)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			var err error
			if tc.resp == nil {
				err = (*Resp)(nil).Encode(&buf)
			} else {
				err = tc.resp.Encode(&buf)
			}
			if err != nil {
				t.Fatalf("Encode error: %v", err)
			}
			if got := buf.String(); got != tc.want {
				t.Fatalf("Encode = %q, want %q", got, tc.want)
			}

			decoded := &Resp{}
			if err := decoded.Decode(bytes.NewReader(buf.Bytes())); err != nil {
				t.Fatalf("Decode error: %v", err)
			}
			if tc.check != nil {
				tc.check(t, decoded)
			}
		})
	}
}

func TestRespDecodeStreamingAndErrors(t *testing.T) {
	t.Run("two frames in one reader", func(t *testing.T) {
		reader := bufio.NewReader(strings.NewReader("+OK\r\n:12\r\n"))

		first := &Resp{}
		if err := first.Decode(reader); err != nil {
			t.Fatalf("first Decode error: %v", err)
		}
		if first.Type != RespSimpleString || string(first.Data) != "OK" {
			t.Fatalf("first frame = %#v, want simple string OK", first)
		}

		second := &Resp{}
		if err := second.Decode(reader); err != nil {
			t.Fatalf("second Decode error: %v", err)
		}
		if second.Type != RespInteger || second.Integer != 12 {
			t.Fatalf("second frame = %#v, want integer 12", second)
		}
	})

	t.Run("nested array", func(t *testing.T) {
		decoded := &Resp{}
		err := decoded.Decode(strings.NewReader("*2\r\n*2\r\n+OK\r\n:1\r\n$3\r\nfoo\r\n"))
		if err != nil {
			t.Fatalf("Decode error: %v", err)
		}
		if decoded.Type != RespArray || len(decoded.Array) != 2 {
			t.Fatalf("decoded = %#v, want outer array", decoded)
		}
		if nested := decoded.Array[0]; nested.Type != RespArray || len(nested.Array) != 2 {
			t.Fatalf("nested frame = %#v, want inner array", nested)
		}
		if bulk := decoded.Array[1]; bulk.Type != RespBulkString || string(bulk.Data) != "foo" {
			t.Fatalf("bulk frame = %#v, want foo", bulk)
		}
	})

	t.Run("one byte reader", func(t *testing.T) {
		decoded := &Resp{}
		err := decoded.Decode(iotest.OneByteReader(bytes.NewBufferString("$5\r\nhello\r\n")))
		if err != nil {
			t.Fatalf("Decode error: %v", err)
		}
		if decoded.Type != RespBulkString || string(decoded.Data) != "hello" {
			t.Fatalf("decoded = %#v, want bulk string hello", decoded)
		}
	})

	t.Run("array truncated between elements returns ErrUnexpectedEOF", func(t *testing.T) {
		decoded := &Resp{}
		err := decoded.Decode(strings.NewReader("*2\r\n$3\r\nfoo\r\n"))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("Decode err = %v, want io.ErrUnexpectedEOF", err)
		}
	})

	invalidFrames := []string{
		"",
		"*abc\r\n",
		"$abc\r\n",
		"$+5\r\nhello\r\n",
		"*+1\r\n$1\r\na\r\n",
		":+5\r\n",
		"$-2\r\n",
		"$5\r\nhell",
		"$5\r\nhelloXX",
		":abc\r\n",
		":123",
		"@bad\r\n",
		"*1048577\r\n",
		"$67108865\r\n",
		"+" + strings.Repeat("a", maxLineBytes+1) + "\r\n",
		strings.Repeat("*1\r\n", maxArrayDepth+1) + "$1\r\na\r\n",
	}
	for _, frame := range invalidFrames {
		label := frame
		if len(label) > 24 {
			label = label[:24] + "..."
		}
		t.Run("invalid "+label, func(t *testing.T) {
			decoded := &Resp{}
			if err := decoded.Decode(strings.NewReader(frame)); err == nil {
				t.Fatalf("Decode(%q) expected error, got nil", label)
			}
		})
	}
}

func TestRespEncodeErrors(t *testing.T) {
	cyclic := &Resp{Type: RespArray}
	cyclic.Array = []*Resp{cyclic}

	tests := []struct {
		name string
		resp *Resp
	}{
		{name: "simple string containing CR", resp: &Resp{Type: RespSimpleString, Data: []byte("bad\rvalue")}},
		{name: "simple string containing LF", resp: &Resp{Type: RespSimpleString, Data: []byte("bad\nvalue")}},
		{name: "error containing CR", resp: &Resp{Type: RespError, Data: []byte("bad\rvalue")}},
		{name: "unsupported integer value", resp: &Resp{Type: RespInteger, Value: "123"}},
		{name: "unsupported bulk value", resp: &Resp{Type: RespBulkString, Value: 123}},
		{name: "unsupported array value", resp: &Resp{Type: RespArray, Value: "bad"}},
		{name: "unsupported inferred value", resp: &Resp{Value: struct{}{}}},
		{name: "unsupported type", resp: &Resp{Type: 'X', Data: []byte("bad")}},
		{name: "cyclic array exceeds depth", resp: cyclic},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := tc.resp.Encode(&buf); err == nil {
				t.Fatal("Encode expected error, got nil")
			}
		})
	}
}
