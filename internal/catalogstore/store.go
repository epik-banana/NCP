// Package catalogstore implements the gRPC Manga Catalog Service on SQLite.
package catalogstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	_ "modernc.org/sqlite"

	pb "mangahub/catalogpb"
)

//go:embed seed.json
var seedJSON []byte

type seedItem struct {
	ID            string   `json:"id"`
	Title         string   `json:"title"`
	Author        string   `json:"author"`
	Genres        []string `json:"genres"`
	Status        string   `json:"status"`
	TotalChapters int      `json:"total_chapters"`
	Description   string   `json:"description"`
}

const schema = `
CREATE TABLE IF NOT EXISTS manga (
	id             TEXT PRIMARY KEY,
	title          TEXT NOT NULL,
	author         TEXT NOT NULL,
	genres         TEXT NOT NULL,
	status         TEXT NOT NULL,
	total_chapters INTEGER NOT NULL CHECK (total_chapters >= 0),
	description    TEXT NOT NULL
);`

// Server implements pb.CatalogServiceServer.
type Server struct {
	pb.UnimplementedCatalogServiceServer
	db *sql.DB
}

// Open opens (creating if needed) the catalog database and seeds it when empty.
func Open(path string) (*Server, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	s := &Server{db: db}
	if err := s.seedIfEmpty(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Server) Close() error { return s.db.Close() }

func (s *Server) seedIfEmpty() error {
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM manga`).Scan(&n); err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	var items []seedItem
	if err := json.Unmarshal(seedJSON, &items); err != nil {
		return fmt.Errorf("parse seed.json: %w", err)
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, it := range items {
		_, err := tx.Exec(`INSERT INTO manga(id,title,author,genres,status,total_chapters,description) VALUES(?,?,?,?,?,?,?)`,
			it.ID, it.Title, it.Author, strings.Join(it.Genres, ","), it.Status, it.TotalChapters, it.Description)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

type scanner interface{ Scan(dest ...any) error }

const cols = `id,title,author,genres,status,total_chapters,description`

func scanManga(sc scanner) (*pb.Manga, error) {
	m := &pb.Manga{}
	var genres string
	var total int
	if err := sc.Scan(&m.Id, &m.Title, &m.Author, &genres, &m.Status, &total, &m.Description); err != nil {
		return nil, err
	}
	m.TotalChapters = int32(total)
	if genres != "" {
		m.Genres = strings.Split(genres, ",")
	}
	return m, nil
}

// SearchManga returns manga whose title, author or genres contain the query.
func (s *Server) SearchManga(ctx context.Context, req *pb.SearchRequest) (*pb.SearchResponse, error) {
	q := "%" + strings.TrimSpace(req.GetQuery()) + "%"
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+cols+` FROM manga WHERE title LIKE ? OR author LIKE ? OR genres LIKE ? ORDER BY title LIMIT 50`, q, q, q)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query failed: %v", err)
	}
	defer rows.Close()
	resp := &pb.SearchResponse{}
	for rows.Next() {
		m, err := scanManga(rows)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "scan failed: %v", err)
		}
		resp.Manga = append(resp.Manga, m)
	}
	return resp, rows.Err()
}

// GetManga returns one manga or NotFound.
func (s *Server) GetManga(ctx context.Context, req *pb.GetRequest) (*pb.Manga, error) {
	if strings.TrimSpace(req.GetId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	m, err := scanManga(s.db.QueryRowContext(ctx, `SELECT `+cols+` FROM manga WHERE id = ?`, req.GetId()))
	if err == sql.ErrNoRows {
		return nil, status.Errorf(codes.NotFound, "manga %q not found", req.GetId())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "query failed: %v", err)
	}
	return m, nil
}

// UpdateChapters sets total_chapters. It may not decrease.
func (s *Server) UpdateChapters(ctx context.Context, req *pb.UpdateChaptersRequest) (*pb.Manga, error) {
	cur, err := s.GetManga(ctx, &pb.GetRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	if req.GetTotalChapters() < cur.TotalChapters {
		return nil, status.Errorf(codes.InvalidArgument,
			"total_chapters cannot decrease (current %d, requested %d)", cur.TotalChapters, req.GetTotalChapters())
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE manga SET total_chapters = ? WHERE id = ?`, req.GetTotalChapters(), req.GetId()); err != nil {
		return nil, status.Errorf(codes.Internal, "update failed: %v", err)
	}
	return s.GetManga(ctx, &pb.GetRequest{Id: req.GetId()})
}
