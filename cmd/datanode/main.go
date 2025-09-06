package main

import (
    "context"
    "log"
    "os"
    "os/signal"
    "syscall"
    "example.com/mariana/internal/cluster/datanode"
)

func main() {
    addr := getenv("MAR_ADDR", ":19011")
    coord := getenv("MAR_COORD", "http://localhost:19001")
    n := datanode.New(addr, coord)
    if err := n.Serve(); err != nil { log.Fatal(err) }
    sig := make(chan os.Signal, 1)
    signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
    <-sig
    _ = n.Close(context.Background())
}

func getenv(k, d string) string { if v := os.Getenv(k); v != "" { return v }; return d }

