package miniredis

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	// Layered safety bounds prevent a single malformed length prefix or nested
	// frame from triggering OOM or goroutine stack overflow before reading data.
	maxLineBytes  = 64 * 1024
	maxBulkBytes  = 64 * 1024 * 1024
	maxArrayLen   = 1024 * 1024
	maxArrayDepth = 32
)

// Resp represents a RESP2 frame.
// Callers may populate either the typed fields (Data, Integer, Array, Err)
// or Value when encoding; Decode always populates the matching typed fields.
type Resp struct {
	Type    byte
	Data    []byte
	Integer int64
	Array   []*Resp
	Err     error
	Value   any
}

const (
	RespSimpleString byte = '+'
	RespError        byte = '-'
	RespInteger      byte = ':'
	RespBulkString   byte = '$'
	RespArray        byte = '*'
)

// Encode writes the RESP2 wire representation of r to w.
// A nil *Resp encodes as a RESP2 Null Bulk String ($-1\r\n).
func (r *Resp) Encode(w io.Writer) error {
	return r.encode(w, 0)
}

func (r *Resp) encode(w io.Writer, depth int) error {
	if r == nil {
		_, err := io.WriteString(w, "$-1\r\n")
		return err
	}
	if depth > maxArrayDepth {
		return errors.New("resp array nesting too deep")
	}

	respType, err := r.resolveType()
	if err != nil {
		return err
	}

	switch respType {
	case RespSimpleString:
		return encodeInlineLine(w, '+', r.Data, r.Value, false)
	case RespError:
		if r.Err != nil {
			return encodeInlineLine(w, '-', []byte(r.Err.Error()), nil, true)
		}
		return encodeInlineLine(w, '-', r.Data, r.Value, true)
	case RespInteger:
		integer, err := r.resolveInteger()
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(w, ":%d\r\n", integer)
		return err
	case RespBulkString:
		return r.encodeBulkString(w)
	case RespArray:
		return r.encodeArray(w, depth)
	default:
		return fmt.Errorf("unsupported RESP type: %q", respType)
	}
}

func (r *Resp) resolveType() (byte, error) {
	if r.Type != 0 {
		return r.Type, nil
	}
	switch {
	case r.Err != nil:
		return RespError, nil
	case r.Array != nil:
		return RespArray, nil
	case r.Data != nil:
		return RespBulkString, nil
	case r.Value != nil:
		switch r.Value.(type) {
		case string, []byte:
			return RespBulkString, nil
		case error:
			return RespError, nil
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return RespInteger, nil
		case []*Resp, []Resp:
			return RespArray, nil
		default:
			return 0, fmt.Errorf("unsupported RESP value type %T", r.Value)
		}
	case r.Integer != 0:
		return RespInteger, nil
	default:
		return RespBulkString, nil
	}
}

func encodeInlineLine(w io.Writer, prefix byte, data []byte, val any, allowError bool) error {
	if data == nil && val != nil {
		switch v := val.(type) {
		case []byte:
			data = v
		case string:
			data = []byte(v)
		case error:
			if !allowError {
				return fmt.Errorf("unsupported value type %T for %c", val, prefix)
			}
			data = []byte(v.Error())
		default:
			return fmt.Errorf("unsupported value type %T for %c", val, prefix)
		}
	}
	if containsCRLF(data) {
		return fmt.Errorf("%c frame cannot contain CR or LF", prefix)
	}
	if _, err := w.Write([]byte{prefix}); err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	_, err := io.WriteString(w, "\r\n")
	return err
}

func (r *Resp) resolveInteger() (int64, error) {
	if r.Value != nil {
		return integerValue(r.Value)
	}
	return r.Integer, nil
}

func (r *Resp) encodeBulkString(w io.Writer) error {
	data := r.Data
	if data == nil && r.Value != nil {
		switch value := r.Value.(type) {
		case []byte:
			data = value
		case string:
			data = []byte(value)
		default:
			return fmt.Errorf("unsupported bulk string value type %T", r.Value)
		}
	}
	if data == nil {
		_, err := io.WriteString(w, "$-1\r\n")
		return err
	}
	if len(data) > maxBulkBytes {
		return errors.New("bulk string exceeds maximum size")
	}
	if _, err := fmt.Fprintf(w, "$%d\r\n", len(data)); err != nil {
		return err
	}
	if _, err := w.Write(data); err != nil {
		return err
	}
	_, err := io.WriteString(w, "\r\n")
	return err
}

func (r *Resp) encodeArray(w io.Writer, depth int) error {
	array := r.Array
	if array == nil && r.Value != nil {
		switch value := r.Value.(type) {
		case []*Resp:
			array = value
		case []Resp:
			array = make([]*Resp, len(value))
			for i := range value {
				array[i] = &value[i]
			}
		default:
			return fmt.Errorf("unsupported array value type %T", r.Value)
		}
	}
	if array == nil {
		_, err := io.WriteString(w, "*-1\r\n")
		return err
	}
	if len(array) > maxArrayLen {
		return errors.New("array length exceeds maximum size")
	}
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(array)); err != nil {
		return err
	}
	for _, item := range array {
		if err := item.encode(w, depth+1); err != nil {
			return err
		}
	}
	return nil
}

// Decode reads a single RESP2 frame from reader into r.
// An io.EOF at the very first byte of a top-level frame is returned unchanged;
// EOF mid-frame or mid-array returns io.ErrUnexpectedEOF.
func (r *Resp) Decode(reader io.Reader) error {
	if r == nil {
		return errors.New("nil RESP receiver")
	}
	var first [1]byte
	if _, err := io.ReadFull(reader, first[:]); err != nil {
		return err
	}
	return r.decodeFromFirst(reader, first[0], 0)
}

func (r *Resp) decodeFromFirst(reader io.Reader, prefix byte, depth int) error {
	*r = Resp{Type: prefix}

	switch prefix {
	case RespSimpleString, RespError:
		line, err := readLine(reader)
		if err != nil {
			return err
		}
		r.Data = line
		if prefix == RespError {
			r.Err = errors.New(string(line))
			r.Value = r.Err
		} else {
			r.Value = string(line)
		}
		return nil
	case RespInteger:
		line, err := readLine(reader)
		if err != nil {
			return err
		}
		integer, err := parseStrictInt64(line)
		if err != nil {
			return err
		}
		r.Data = line
		r.Integer = integer
		r.Value = integer
		return nil
	case RespBulkString:
		return r.decodeBulkString(reader)
	case RespArray:
		return r.decodeArray(reader, depth)
	default:
		return errors.New("unsupported RESP type")
	}
}

func (r *Resp) decodeBulkString(reader io.Reader) error {
	length, err := readLength(reader, maxBulkBytes)
	if err != nil {
		return err
	}
	if length < 0 {
		r.Data = nil
		r.Value = nil
		return nil
	}
	data := make([]byte, length+2)
	if _, err := io.ReadFull(reader, data); err != nil {
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if data[length] != '\r' || data[length+1] != '\n' {
		return errors.New("invalid protocol")
	}
	r.Data = data[:length:length]
	r.Value = r.Data
	return nil
}

func (r *Resp) decodeArray(reader io.Reader, depth int) error {
	if depth >= maxArrayDepth {
		return errors.New("resp array nesting too deep")
	}
	count, err := readLength(reader, maxArrayLen)
	if err != nil {
		return err
	}
	if count < 0 {
		r.Array = nil
		r.Value = nil
		return nil
	}
	r.Array = make([]*Resp, count)
	var first [1]byte
	for i := range count {
		if _, err := io.ReadFull(reader, first[:]); err != nil {
			if err == io.EOF {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		item := &Resp{}
		if err := item.decodeFromFirst(reader, first[0], depth+1); err != nil {
			return err
		}
		r.Array[i] = item
	}
	r.Value = r.Array
	return nil
}

// Parse reads a single client command from r, supporting RESP2 Arrays of Bulk
// Strings and inline space-delimited commands.
func Parse(r io.Reader) ([][]byte, error) {
	var first [1]byte
	if _, err := io.ReadFull(r, first[:]); err != nil {
		return nil, err
	}

	switch first[0] {
	case RespArray:
		var frame Resp
		if err := frame.decodeFromFirst(r, RespArray, 0); err != nil {
			return nil, err
		}
		if frame.Array == nil {
			return nil, nil
		}
		result := make([][]byte, len(frame.Array))
		for i, elem := range frame.Array {
			if elem == nil || elem.Type != RespBulkString {
				return nil, errors.New("unsupported RESP type")
			}
			result[i] = elem.Data
		}
		return result, nil
	case RespSimpleString, RespError, RespInteger, RespBulkString, '\r', '\n':
		return nil, errors.New("invalid protocol")
	default:
		rest, err := readLine(r)
		if err != nil {
			return nil, err
		}
		line := make([]byte, 1+len(rest))
		line[0] = first[0]
		copy(line[1:], rest)
		fields := strings.Fields(string(line))
		if len(fields) == 0 {
			return nil, errors.New("invalid protocol")
		}
		result := make([][]byte, len(fields))
		for i, f := range fields {
			result[i] = []byte(f)
		}
		return result, nil
	}
}

func readLength(r io.Reader, maxLen int) (int, error) {
	line, err := readLine(r)
	if err != nil {
		return 0, err
	}
	n, err := parseStrictInt64(line)
	if err != nil {
		return 0, err
	}
	if n < -1 || n > int64(maxLen) {
		return 0, errors.New("invalid number")
	}
	return int(n), nil
}

func parseStrictInt64(line []byte) (int64, error) {
	if len(line) == 0 {
		return 0, errors.New("invalid integer")
	}
	// RESP2 integers/lengths do not permit leading '+' or whitespace.
	start := 0
	if line[0] == '-' {
		if len(line) == 1 {
			return 0, errors.New("invalid integer")
		}
		start = 1
	}
	for i := start; i < len(line); i++ {
		if line[i] < '0' || line[i] > '9' {
			return 0, errors.New("invalid integer")
		}
	}
	return strconv.ParseInt(string(line), 10, 64)
}

func readLine(r io.Reader) ([]byte, error) {
	line := make([]byte, 0, 32)
	var b [1]byte
	for {
		if len(line) >= maxLineBytes {
			return nil, errors.New("line too long")
		}
		if _, err := io.ReadFull(r, b[:]); err != nil {
			if err == io.EOF {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}

		switch b[0] {
		case '\r':
			if _, err := io.ReadFull(r, b[:]); err != nil {
				if err == io.EOF {
					return nil, fmt.Errorf("unexpected EOF after \\r: %w", io.ErrUnexpectedEOF)
				}
				return nil, err
			}
			if b[0] != '\n' {
				return nil, errors.New("expected \\n after \\r")
			}
			return line, nil
		case '\n':
			return nil, errors.New("unexpected \\n without \\r")
		default:
			line = append(line, b[0])
		}
	}
}

func containsCRLF(data []byte) bool {
	for _, b := range data {
		if b == '\r' || b == '\n' {
			return true
		}
	}
	return false
}

func integerValue(value any) (int64, error) {
	switch number := value.(type) {
	case int:
		return int64(number), nil
	case int8:
		return int64(number), nil
	case int16:
		return int64(number), nil
	case int32:
		return int64(number), nil
	case int64:
		return number, nil
	case uint:
		if uint64(number) > ^uint64(0)>>1 {
			return 0, errors.New("integer overflow")
		}
		return int64(number), nil
	case uint8:
		return int64(number), nil
	case uint16:
		return int64(number), nil
	case uint32:
		return int64(number), nil
	case uint64:
		if number > ^uint64(0)>>1 {
			return 0, errors.New("integer overflow")
		}
		return int64(number), nil
	default:
		return 0, fmt.Errorf("unsupported integer type %T", value)
	}
}
