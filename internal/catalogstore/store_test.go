package catalogstore

import (
	"context"
	"path/filepath"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "mangahub/catalogpb"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "catalog.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestSeedAndSearch(t *testing.T) {
	s := newTestServer(t)
	ctx := context.Background()

	all, err := s.SearchManga(ctx, &pb.SearchRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all.Manga) < 30 {
		t.Fatalf("expected at least 30 seeded manga, got %d", len(all.Manga))
	}

	res, err := s.SearchManga(ctx, &pb.SearchRequest{Query: "one piece"})
	if err != nil || len(res.Manga) != 1 || res.Manga[0].Id != "one-piece" {
		t.Fatalf("search for 'one piece' failed: %v %+v", err, res)
	}

	none, err := s.SearchManga(ctx, &pb.SearchRequest{Query: "zzzz-no-such-title"})
	if err != nil || len(none.Manga) != 0 {
		t.Fatalf("expected empty result, got %v %+v", err, none)
	}
}

func TestGetErrors(t *testing.T) {
	s := newTestServer(t)
	ctx := context.Background()

	if _, err := s.GetManga(ctx, &pb.GetRequest{Id: "nope"}); status.Code(err) != codes.NotFound {
		t.Fatalf("want NotFound, got %v", err)
	}
	if _, err := s.GetManga(ctx, &pb.GetRequest{Id: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("want InvalidArgument, got %v", err)
	}
}

func TestUpdateChapters(t *testing.T) {
	s := newTestServer(t)
	ctx := context.Background()

	m, err := s.GetManga(ctx, &pb.GetRequest{Id: "one-piece"})
	if err != nil {
		t.Fatal(err)
	}
	up, err := s.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: "one-piece", TotalChapters: m.TotalChapters + 1})
	if err != nil || up.TotalChapters != m.TotalChapters+1 {
		t.Fatalf("update failed: %v %+v", err, up)
	}
	if _, err := s.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: "one-piece", TotalChapters: 1}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("decreasing chapters must be InvalidArgument, got %v", err)
	}
	if _, err := s.UpdateChapters(ctx, &pb.UpdateChaptersRequest{Id: "nope", TotalChapters: 5}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown id must be NotFound, got %v", err)
	}
}
