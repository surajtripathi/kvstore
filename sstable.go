package kvstore

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"
	"os"
)

type kvPair struct {
	key     string
	value   string
	deleted bool
}

func WriteSSTable(path string, entries []kvPair) error {
	/*
			+-----------+-----+-----------+-------+
			| keyLen(4) | key | valLen(4) | value |
			+-----------+-----+-----------+-------+
						+-----------+-----+-----------------------+
		tombstone		| keyLen(4) | key | valLen(4) = MaxUint32 |
						+-----------+-----+-----------------------+

	*/
	file, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		buf := encode(entry)
		if _, err := file.Write(buf); err != nil {
			return err
		}
	}

	if err := file.Sync(); err != nil {
		return err
	}

	if err := file.Close(); err != nil {
		return err
	}

	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	return nil
}

func encode(entry kvPair) []byte {
	keyBytes := []byte(entry.key)
	valueBytes := []byte(entry.value)

	keyLen := len(keyBytes)
	valueLen := len(valueBytes)
	if entry.deleted {
		valueLen = 0
	}
	bodyLen := 4 + keyLen + 4 + valueLen

	buf := make([]byte, bodyLen)
	offset := 0
	binary.BigEndian.PutUint32(buf[offset:4], uint32(keyLen))
	offset += 4
	copy(buf[offset:offset+keyLen], keyBytes)
	offset += keyLen
	if entry.deleted {
		binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(math.MaxUint32))
		return buf
	}
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(valueLen))
	offset += 4
	copy(buf[offset:offset+valueLen], valueBytes)
	return buf
}

func ReadSSTable(path string) ([]kvPair, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	r := bufio.NewReader(file)
	kvs := make([]kvPair, 0)
	for {
		keyLenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, keyLenBuf); err != nil {
			return kvs, nil
		}
		keyLen := binary.BigEndian.Uint32(keyLenBuf)
		keyBuf := make([]byte, keyLen)
		if _, err := io.ReadFull(r, keyBuf); err != nil {
			return kvs, nil
		}
		key := string(keyBuf)
		valueLenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, valueLenBuf); err != nil {
			return kvs, nil
		}
		valueLen := binary.BigEndian.Uint32(valueLenBuf)
		value := ""
		deleted := false
		if valueLen == math.MaxUint32 {
			deleted = true
		} else {
			valueBuf := make([]byte, valueLen)
			if _, err := io.ReadFull(r, valueBuf); err != nil {
				return kvs, nil
			}
			value = string(valueBuf)
		}
		kv := kvPair{key, value, deleted}
		kvs = append(kvs, kv)
	}
}
