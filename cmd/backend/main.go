// Command backend runs the Gin HTTP/REST + TCP + UDP + WebSocket server.
package main

import (
	"log"
	"net"
	"time"

	"mangahub/internal/backend"
	"mangahub/internal/config"
)

func main() {
	httpAddr := config.Get("HTTP_ADDR", ":8080")
	tcpAddr := config.Get("TCP_ADDR", ":9090")
	udpAddr := config.Get("UDP_ADDR", ":9091")

	db, err := backend.OpenDB(config.Get("BACKEND_DB", "backend.db"))
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	defer db.Close()

	cat, err := backend.NewCatalogClient(config.Get("CATALOG_ADDR", "localhost:9092"), 2*time.Second)
	if err != nil {
		log.Fatalf("catalog client: %v", err)
	}
	defer cat.Close()

	auth := backend.NewAuth(config.Get("JWT_SECRET", "change-me"))
	verify := func(tok string) (int64, error) {
		cl, err := auth.Parse(tok)
		if err != nil {
			return 0, err
		}
		return cl.UID, nil
	}

	app := &backend.App{
		DB: db, Auth: auth, Catalog: cat,
		TCP: backend.NewTCPHub(verify), UDP: backend.NewUDPHub(verify), WS: backend.NewWSHub(),
		AdminUser: config.Get("ADMIN_USERNAME", "admin"),
	}

	tcpLn, err := net.Listen("tcp", tcpAddr)
	if err != nil {
		log.Fatalf("tcp listen %s: %v", tcpAddr, err)
	}
	go func() { log.Printf("tcp hub listening on %s", tcpAddr); log.Println(app.TCP.Serve(tcpLn)) }()

	ua, err := net.ResolveUDPAddr("udp", udpAddr)
	if err != nil {
		log.Fatalf("udp addr %s: %v", udpAddr, err)
	}
	uc, err := net.ListenUDP("udp", ua)
	if err != nil {
		log.Fatalf("udp listen %s: %v", udpAddr, err)
	}
	go func() { log.Printf("udp hub listening on %s", udpAddr); log.Println(app.UDP.Serve(uc)) }()

	log.Printf("http+ws listening on %s", httpAddr)
	if err := app.Router().Run(httpAddr); err != nil {
		log.Fatal(err)
	}
}
