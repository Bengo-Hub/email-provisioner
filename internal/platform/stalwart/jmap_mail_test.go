package stalwart

import (
	"encoding/json"
	"testing"
)

func TestDownloadPathFrom(t *testing.T) {
	cases := map[string]string{
		"https://mail-admin.codevertexafrica.com/jmap/download/{accountId}/{blobId}/{name}?accept={type}": "/jmap/download/{accountId}/{blobId}/{name}?accept={type}",
		"/jmap/download/{accountId}/{blobId}/{name}":                                                      "/jmap/download/{accountId}/{blobId}/{name}",
		"":                         fallbackDownloadPath,
		"https://host-only":        fallbackDownloadPath,
		"https://h/no-placeholder": fallbackDownloadPath,
	}
	for in, want := range cases {
		if got := downloadPathFrom(in); got != want {
			t.Errorf("downloadPathFrom(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestInboundEmailDecodesHeaderProperties(t *testing.T) {
	raw := `{"id":"e1","messageId":["m@x"],"header:Auto-Submitted:asText":"auto-replied",
		"header:X-Spam-Status:asText":"Yes, score=8","textBody":[{"partId":"1"}],
		"bodyValues":{"1":{"value":"hi"}}}`
	var e InboundEmail
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatal(err)
	}
	if e.AutoSubmitted != "auto-replied" || e.SpamStatus != "Yes, score=8" || e.Text() != "hi" {
		t.Fatalf("decoded %+v", e)
	}
}
