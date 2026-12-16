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
