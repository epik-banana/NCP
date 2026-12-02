// Command catalog runs the gRPC Manga Catalog Service (separate process).
package main

import (
	"log"
	"net"
	"os"
	"os/signal"

	"google.golang.org/grpc"

	pb "mangahub/catalogpb"
	"mangahub/internal/catalogstore"
	"mangahub/internal/config"
)

func main() {
	listen := config.Get("CATALOG_LISTEN", ":9092")
	dbPath := config.Get("CATALOG_DB", "catalog.db")

	srv, err := catalogstore.Open(dbPath)
	if err != nil {
		log.Fatalf("open catalog db: %v", err)
	}
	defer srv.Close()

	lis, err := net.Listen("tcp", listen)
	if err != nil {
		log.Fatalf("listen %s: %v", listen, err)
	}
	g := grpc.NewServer()
	pb.RegisterCatalogServiceServer(g, srv)

	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, os.Interrupt)
		<-c
		log.Println("catalog: shutting down")
		g.GracefulStop()
	}()

	log.Printf("catalog gRPC service listening on %s (db=%s)", listen, dbPath)
	if err := g.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
