package ai

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
)

// fileAccount uses the same opaque account identity for a base URL and credential as the TypeScript service.
func (provider *ChatProvider) fileAccount() string {
	digest := sha256.Sum256([]byte(provider.baseURL + "\n" + provider.key))
	return hex.EncodeToString(digest[:8])
}

// uploadDocument streams an authorized immutable object in the provider's user-data multipart request.
func (provider *ChatProvider) uploadDocument(ctx context.Context, document ModelDocument, reader io.Reader) (string, error) {
	var envelope bytes.Buffer
	form := multipart.NewWriter(&envelope)
	if err := form.WriteField("purpose", "user_data"); err != nil {
		return "", err
	}
	header := textproto.MIMEHeader{}
	header.Set("Content-Type", document.MediaType)
	header.Set("Content-Disposition", mime.FormatMediaType("form-data", map[string]string{"name": "file", "filename": document.Name}))
	if _, err := form.CreatePart(header); err != nil {
		return "", err
	}
	prefixLength := envelope.Len()
	if err := form.Close(); err != nil {
		return "", err
	}
	content := envelope.Bytes()
	parts := io.MultiReader(bytes.NewReader(content[:prefixLength]), io.LimitReader(reader, document.Size), bytes.NewReader(content[prefixLength:]))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, provider.baseURL+"/files", parts)
	if err != nil {
		return "", errors.New("AI file upload could not be prepared")
	}
	request.Header.Set("Authorization", "Bearer "+provider.key)
	request.Header.Set("Content-Type", form.FormDataContentType())
	request.ContentLength = int64(len(content)) + document.Size
	response, err := provider.sendHTTP(request)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		var inactivity *ProviderInactivityError
		if errors.As(err, &inactivity) {
			return "", inactivity
		}
		return "", errors.New("AI file upload connection failed")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return "", fmt.Errorf("AI file upload returned HTTP %d", response.StatusCode)
	}
	const receiptLimit = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(response.Body, receiptLimit+1))
	var inactivity *ProviderInactivityError
	if errors.As(err, &inactivity) {
		return "", inactivity
	}
	var receipt struct{ ID string }
	if err != nil || len(raw) > receiptLimit || json.Unmarshal(raw, &receipt) != nil || !validProviderFileID(receipt.ID) {
		return "", errors.New("AI file upload returned an invalid receipt")
	}
	return receipt.ID, nil
}
