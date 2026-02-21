package cosmos

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// GenerateAuthToken creates an authorization token for Cosmos DB REST API requests.
// The token format is: type={type}&ver={version}&sig={signature}
// where signature = Base64(HMAC-SHA256(key, stringToSign))
// and stringToSign = verb\nresourceType\nresourceLink\ndate\n\n
func GenerateAuthToken(verb, resourceType, resourceLink, date, key string) (string, error) {
	decodedKey, err := base64.StdEncoding.DecodeString(key)
	if err != nil {
		return "", fmt.Errorf("decoding key: %w", err)
	}

	stringToSign := fmt.Sprintf("%s\n%s\n%s\n%s\n\n",
		strings.ToLower(verb),
		strings.ToLower(resourceType),
		resourceLink,
		strings.ToLower(date),
	)

	mac := hmac.New(sha256.New, decodedKey)
	mac.Write([]byte(stringToSign))
	signature := base64.StdEncoding.EncodeToString(mac.Sum(nil))

	token := fmt.Sprintf("type=master&ver=1.0&sig=%s", signature)
	return url.QueryEscape(token), nil
}

// FormatDate returns the current UTC time formatted as RFC7231 for Cosmos DB REST API headers.
func FormatDate() string {
	return time.Now().UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT")
}
