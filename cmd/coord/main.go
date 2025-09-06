package main

import (
    "log"
    "os"
    "example.com/mariana/internal/cluster/coord"
)

func main() {
    addr := getenv("MAR_ADDR", ":19001")
    c := coord.New(addr)
    if err := c.Serve(); err != nil { log.Fatal(err) }
    select {}
}

func getenv(k, d string) string { if v := os.Getenv(k); v != "" { return v }; return d }

