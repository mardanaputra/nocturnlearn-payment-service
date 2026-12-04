package ui

import (
	"embed"
	"html/template"
	"io"
)

//go:embed index.html mock_pay.html
var assets embed.FS

var (
	indexBytes      []byte
	mockPayTemplate *template.Template
)

func init() {
	var err error
	indexBytes, err = assets.ReadFile("index.html")
	if err != nil {
		panic(err)
	}
	mockPayTemplate, err = template.ParseFS(assets, "mock_pay.html")
	if err != nil {
		panic(err)
	}
}

// IndexHTML returns the raw bytes of the embedded Payment Console dashboard.
func IndexHTML() []byte {
	return indexBytes
}

// MockPayViewData provides safe template values for the mock payment checkout page.
type MockPayViewData struct {
	TransactionID string
	CourseID      string
	Amount        int64
	Currency      string
	PaymentMethod string
	Status        string
	ExpiresAt     string
}

// RenderMockPay renders the interactive mock checkout page into w.
func RenderMockPay(w io.Writer, data MockPayViewData) error {
	return mockPayTemplate.Execute(w, data)
}
