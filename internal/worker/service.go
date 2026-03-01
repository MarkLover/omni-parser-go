package worker

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	pb "github.com/omniparser/api/proto/v1"
	"github.com/omniparser/internal/models"
)

// Server implements the gRPC WorkerService
type Server struct {
	pb.UnimplementedWorkerServiceServer
	providers     map[string]models.Provider
	mu            sync.RWMutex
	startTime     time.Time
	activeSymbols map[string]struct{}
}

func NewServer(providers map[string]models.Provider) *Server {
	return &Server{
		providers:     providers,
		startTime:     time.Now(),
		activeSymbols: make(map[string]struct{}),
	}
}

// StartScraping begins streaming for a symbol
func (s *Server) StartScraping(ctx context.Context, req *pb.StartScrapingRequest) (*pb.StartScrapingResponse, error) {
	slog.Info("received StartScraping request", "symbol", req.Symbol, "provider", req.Provider)
	
	s.mu.Lock()
	defer s.mu.Unlock()

	provider, exists := s.providers[strings.ToLower(req.Provider)]
	if !exists {
		return &pb.StartScrapingResponse{
			Success: false,
			Message: fmt.Sprintf("provider %s not found", req.Provider),
		}, nil
	}

	err := provider.Subscribe([]string{req.Symbol})
	if err != nil {
		return &pb.StartScrapingResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	s.activeSymbols[req.Symbol] = struct{}{}

	return &pb.StartScrapingResponse{
		Success: true,
		Message: fmt.Sprintf("successfully started scraping %s on %s", req.Symbol, req.Provider),
	}, nil
}

// StopScraping stops streaming for a symbol
func (s *Server) StopScraping(ctx context.Context, req *pb.StopScrapingRequest) (*pb.StopScrapingResponse, error) {
	slog.Info("received StopScraping request", "symbol", req.Symbol, "provider", req.Provider)
	
	s.mu.Lock()
	defer s.mu.Unlock()

	provider, exists := s.providers[strings.ToLower(req.Provider)]
	if !exists {
		return &pb.StopScrapingResponse{
			Success: false,
			Message: "provider not found",
		}, nil
	}

	err := provider.Unsubscribe([]string{req.Symbol})
	if err != nil {
		return &pb.StopScrapingResponse{
			Success: false,
			Message: err.Error(),
		}, nil
	}

	delete(s.activeSymbols, req.Symbol)

	return &pb.StopScrapingResponse{
		Success: true,
		Message: fmt.Sprintf("successfully stopped scraping %s", req.Symbol),
	}, nil
}

// GetStatus returns the health and load of the worker
func (s *Server) GetStatus(ctx context.Context, req *pb.GetStatusRequest) (*pb.GetStatusResponse, error) {
	s.mu.RLock()
	defer s.mu.RWMutex.RUnlock()

	symbols := make([]string, 0, len(s.activeSymbols))
	for sym := range s.activeSymbols {
		symbols = append(symbols, sym)
	}

	return &pb.GetStatusResponse{
		Healthy:        true,
		ActiveSymbols:  symbols,
		UptimeSeconds:  int64(time.Since(s.startTime).Seconds()),
	}, nil
}
