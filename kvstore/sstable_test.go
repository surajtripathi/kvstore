package kvstore

import (
	"fmt"
	"testing"
)

func TestWriteReadSSTable(t *testing.T) {
	err := WriteSSTable("sstable_1.data", []kvPair{{key: "key1", value: "value1"}, {key: "key2", value: "value2"}, {key: "deleted", value: "value3", deleted: true}})
	if err != nil {
		return
	}
}

func TestReadSSTable(t *testing.T) {
	entries, err := ReadSSTable("sstable/sstable-0.sst")
	if err != nil {
		return
	}
	fmt.Println(len(entries))

	// how to assert thing here
	for _, entry := range entries {
		fmt.Println(entry)
	}
}
