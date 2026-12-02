package backend

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "mangahub/catalogpb"
)

// CatalogClient wraps the gRPC client; every call has a deadline so the
// backend never hangs when the catalog process is down.
type CatalogClient struct {
	conn    *grpc.ClientConn
	client  pb.CatalogServiceClient
	timeout time.Duration
}

func NewCatalogClient(addr string, timeout time.Duration) (*CatalogClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &CatalogClient{conn: conn, client: pb.NewCatalogServiceClient(conn), timeout: timeout}, nil
}

func (c *CatalogClient) Close() error { return c.conn.Close() }

func (c *CatalogClient) Search(parent context.Context, q string) ([]*pb.Manga, error) {
	ctx, cancel := context.WithTimeout(parent, c.timeout)
	defer cancel()
	r, err := c.client.SearchManga(ctx, &pb.SearchRequest{Query: q})
	if err != nil {
		return nil, err
	}
	return r.Manga, nil
}

func (c *CatalogClient) Get(parent context.Context, id string) (*pb.Manga, error) {
	ctx, cancel := context.WithTimeout(parent, c.timeout)
	defer cancel()
	return c.client.GetManga(ctx, &pb.GetRequest{Id: id})
}

func (c *CatalogClient) UpdateChapters(parent context.Context, id string, total int32) (*pb.Manga, error) {
	ctx, cancel := context.WithTimeout(parent, c.timeout)
	defer cancel()
	return c.client.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: id, TotalChapters: total})
}
