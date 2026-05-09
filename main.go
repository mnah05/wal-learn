package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"

	tinywal "github.com/mnah05/wal-learn/wal"
)

const walPath = "/tmp/tinywal.log"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "reset" {
		os.Remove(walPath)
		os.Remove(walPath + ".snap")
		fmt.Println("log and snapshot wiped — starting fresh")
	}

	w, err := tinywal.Open(walPath)
	if err != nil {
		log.Fatal(err)
	}
	defer w.Close()

	// --- Restore from checkpoint snapshot, then replay log ---
	store := map[string]string{}

	if data, err := os.ReadFile(walPath + ".snap"); err == nil {
		if err := json.Unmarshal(data, &store); err != nil {
			log.Printf("warning: corrupt snapshot, starting fresh: %v", err)
			store = map[string]string{}
		} else {
			fmt.Printf("restored %d entries from snapshot\n", len(store))
		}
	} else {
		fmt.Println("no snapshot — fresh start")
	}

	w.Replay(func(op byte, key, value string) {
		switch op {
		case tinywal.OpPut:
			store[key] = value
		case tinywal.OpDelete:
			delete(store, key)
		}
	})

	must(put(w, store, "name", "hasan"))
	must(put(w, store, "project", "runix"))
	must(put(w, store, "lang", "go"))
	must(del(w, store, "lang"))

	// Snapshot the store and clear the log
	if err := w.Checkpoint(store); err != nil {
		log.Fatal(err)
	}

	fmt.Println("\nwrote: PUT name=hasan, PUT project=runix, PUT lang=go, DELETE lang")
	fmt.Println("run again to see recovery ↑")
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func put(w *tinywal.WAL, store map[string]string, k, v string) error {
	if err := w.Put(k, v); err != nil {
		return err
	}
	store[k] = v
	return nil
}

func del(w *tinywal.WAL, store map[string]string, k string) error {
	if err := w.Delete(k); err != nil {
		return err
	}
	delete(store, k)
	return nil
}
