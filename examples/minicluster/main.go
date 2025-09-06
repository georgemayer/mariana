package main

import (
    "context"
    "fmt"
    "log"
    "time"
    coordpkg "example.com/mariana/internal/cluster/coord"
    nodepkg "example.com/mariana/internal/cluster/datanode"
    routerpkg "example.com/mariana/internal/cluster/router"
)

func main() {
    coordAddr := ":19001"
    c := coordpkg.New(coordAddr)
    if err := c.Serve(); err != nil { log.Fatal(err) }
    time.Sleep(100 * time.Millisecond)

    dn1 := nodepkg.New(":19011", fmt.Sprintf("http://localhost%v", coordAddr))
    _ = dn1.Serve()
    dn2 := nodepkg.New(":19012", fmt.Sprintf("http://localhost%v", coordAddr))
    _ = dn2.Serve()
    r := routerpkg.New(":19021", fmt.Sprintf("http://localhost%v", coordAddr))
    _ = r.Serve()

    log.Println("Mini cluster running:")
    log.Println("Coordinator:", fmt.Sprintf("http://localhost%v", coordAddr))
    log.Println("Data nodes: http://localhost:19011, http://localhost:19012")
    log.Println("Router:     http://localhost:19021 (gRPC :19022)")
    log.Println("Metrics:    /metrics on each service")

    select {}
    _ = dn1.Close(context.Background())
    _ = dn2.Close(context.Background())
    _ = r.Close(context.Background())
    _ = c.Close()
}

