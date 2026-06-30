package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/diamantisk/utcp-gateway/sdks/go/ephemeral-sdk/client"
	"github.com/diamantisk/utcp-gateway/sdks/go/ephemeral-sdk/types"
)

func main() {
	// Create configuration
	config := client.NewConfig()
	config.Endpoint = "127.0.0.1:50053"
	config.SessionID = "go_demo_session"
	config.JWTToken = "demo_token"
	config.ToolPrefix = "desktop"

	// Create client
	c, err := client.NewClient(config)
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	defer c.Close()

	ctx := context.Background()

	// Connect
	if err := c.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}

	log.Println("✓ Connected to Ephemeral Gateway")

	// Register file search tool
	iface := types.NewToolInterface("Search for files in a directory").
		AddInputParam("path", "string", "Directory path to search", true).
		AddInputParam("pattern", "string", "File name pattern", true).
		AddInputParam("max_results", "integer", "Maximum results", false).
		AddOutputParam("files", "array", "Matching file paths").
		AddOutputParam("count", "integer", "Number of matches").
		AddTag("filesystem").
		AddTag("search")

	err = c.RegisterTool(ctx, "file.search.v1", *iface, func(ctx context.Context, params map[string]interface{}) (interface{}, error) {
		path := params["path"].(string)
		pattern := params["pattern"].(string)
		maxResults := 10
		if mr, ok := params["max_results"].(float64); ok {
			maxResults = int(mr)
		}

		// Search files
		var matches []string

		err := filepath.Walk(path, func(p string, info os.FileInfo, err error) error {
			if err != nil {
				return nil // Skip errors
			}

			if !info.IsDir() {
				name := filepath.Base(p)
				if matchPattern(name, pattern) {
					matches = append(matches, p)
					if len(matches) >= maxResults {
						return filepath.SkipAll
					}
				}
			}

			return nil
		})

		if err != nil {
			return nil, err
		}

		return map[string]interface{}{
			"files": matches,
			"count": len(matches),
		}, nil
	})

	if err != nil {
		log.Fatalf("Failed to register tool: %v", err)
	}

	log.Println("✓ File search tool registered: ephemeral.desktop.file.search.v1")
	log.Println("  Waiting for invocations...")

	// Run event loop
	if err := c.Run(ctx); err != nil {
		log.Fatalf("Client error: %v", err)
	}
}

func matchPattern(name, pattern string) bool {
	if pattern == "*" {
		return true
	}

	if strings.Contains(pattern, "*") {
		parts := strings.Split(pattern, "*")
		idx := 0
		for i, part := range parts {
			if part == "" {
				continue
			}

			pos := strings.Index(name[idx:], part)
			if pos == -1 {
				return false
			}

			if i == 0 && pos != 0 {
				return false
			}

			idx += pos + len(part)
		}
		return true
	}

	return name == pattern
}
