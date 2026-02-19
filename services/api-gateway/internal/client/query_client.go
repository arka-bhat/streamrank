package client

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/arka-bhat/streamrank/api-gateway/internal/models"
)

// QueryClient handles communication with the Query Service
type QueryClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewQueryClient creates a new query service client
func NewQueryClient(baseURL string) *QueryClient {
	return &QueryClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// GetRaceState fetches the current state of a race from Query Service
func (c *QueryClient) GetRaceState(raceID string) (*models.RaceState, error) {
	// build URL
	url := fmt.Sprintf("%s/api/v1/races/%s", c.baseURL, raceID)

	// make req
	response, err := c.httpClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch race state: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("query service returned status %d", response.StatusCode)
	}

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to parse body: %w", err)
	}

	var raceState models.RaceState
	err = json.Unmarshal(body, &raceState)
	if err != nil {
		return nil, fmt.Errorf("failed to parse body: %w", err)
	}

	return &raceState, nil
}

// GetLeaderboard fetches the leaderboard for a race from Query Service
func (c *QueryClient) GetLeaderboard(raceID string) ([]models.LeaderboardEntry, error) {
	// build URL
	url := fmt.Sprintf("%s/api/v1/races/%s/leaderboard", c.baseURL, raceID)

	// make req
	response, err := c.httpClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch race leaderboard: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("query service returned status %d", response.StatusCode)
	}

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to parse body: %w", err)
	}

	var leaderboard []models.LeaderboardEntry
	err = json.Unmarshal(body, &leaderboard)
	if err != nil {
		return nil, fmt.Errorf("failed to parse body: %w", err)
	}

	return leaderboard, nil
}