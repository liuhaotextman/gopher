package miniredis

import (
	"errors"
	"io"
	"strconv"
	"strings"
)

const maxParseNumber = 1073741824

type Resp struct {
}

func (r *Resp) Encode(w io.Writer) {

}

func (r *Resp) Decode(reader io.Reader) {

}

func Parse(r io.Reader) ([][]byte, error) {
	buf := make([]byte, 1)
	_, err := io.ReadFull(r, buf)
	if err != nil {
		return nil, err
	}
	if buf[0] == '\r' || buf[0] == '\n' {
		return nil, errors.New("invalid protocol")
	}
	if buf[0] != '*' {
		buf2, err := readLine(r)
		if err != nil {
			return nil, err
		}
		buf = append(buf, buf2...)
		line := strings.Fields(string(buf))
		result := make([][]byte, len(line))
		for i, s := range line {
			result[i] = []byte(s)
		}
		return result, nil
	}

	count, err := readInteger(r)
	if err != nil {
		return nil, err
	}
	if count < -1 || count > maxParseNumber {
		return nil, errors.New("invalid number")
	}
	if count < 0 {
		return nil, nil
	}

	result := make([][]byte, count)
	for i := range count {
		_, err := io.ReadFull(r, buf)
		if err != nil {
			return nil, err
		}
		switch buf[0] {
		case '$':
			strlen, err := readInteger(r)
			if err != nil {
				return nil, err
			}
			if strlen < -1 || strlen > maxParseNumber {
				return nil, errors.New("invalid number")
			}
			if strlen < 0 {
				result[i] = nil
				continue
			}

			data := make([]byte, strlen+2)
			_, err = io.ReadFull(r, data)
			if err != nil {
				return nil, err
			}
			if string(data[strlen:]) != "\r\n" {
				return nil, errors.New("invalid protocol")
			}
			result[i] = data[:strlen]
		default:
			return nil, errors.New("unsupported RESP type")
		}
	}
	return result, nil
}

func readInteger(r io.Reader) (int, error) {
	line, err := readLine(r)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(string(line))
}

func readLine(r io.Reader) ([]byte, error) {
	var line []byte
	buf := make([]byte, 1)
	bufSize := 0
	for {
		if bufSize >= maxParseNumber {
			return nil, errors.New("too many bytes")
		}
		_, err := io.ReadFull(r, buf)
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}

		switch buf[0] {
		case '\r':
			_, err := io.ReadFull(r, buf)
			if err != nil {
				return nil, errors.New("unexpected EOF after \\r")
			}
			if buf[0] != '\n' {
				return nil, errors.New("expected \\n after \\r")
			}
			return line, nil
		case '\n':
			return nil, errors.New("unexpected \\n after \\r")
		default:
			line = append(line, buf[0])
		}
		bufSize++
	}
}
