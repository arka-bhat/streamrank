package middleware

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// AuthMiddleware validates API keys
type AuthMiddleware struct {
	validKeys map[string]bool
}

// NewAuthMiddleware creates a new auth middleware
func NewAuthMiddleware(apiKeys []string) *AuthMiddleware {
	// Convert slice to map for O(1) lookup
	validKeys := make(map[string]bool)
	for _, key := range apiKeys {
		validKeys[key] = true
	}
	
	return &AuthMiddleware{
		validKeys: validKeys,
	}
}


// Middleware returns a Gin middleware function for API key validation
func (am *AuthMiddleware) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {

		// i am fixating that key comes for header only
		header := c.GetHeader("Authorization")
		if strings.HasPrefix(header, "Bearer ") == false {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Not authorized"})
			c.Abort()
			return
		}

		authKey := strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
		if !am.validKeys[authKey] {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Not authorized"})
			c.Abort()
			return
		}
		
		c.Next()
	}
}

// OptionalMiddleware validates API key if provided, but allows requests without it
// This is useful for public endpoints that have rate limits for anonymous users
// but higher limits for authenticated users
// The handler can then check: c.GetBool("authenticated")
func (am *AuthMiddleware) OptionalMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		header := c.GetHeader("Authorization")
		if strings.HasPrefix(header, "Bearer ") == false {
			c.Set("authenticated", false)
			c.Next()
			return
		}

		authKey := strings.TrimSpace(strings.TrimPrefix(header, "Bearer "))
		if !am.validKeys[authKey] {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Not authorized"})
			c.Abort()
			return
		}
		c.Set("authenticated", true)
		
		c.Next()
	}
}