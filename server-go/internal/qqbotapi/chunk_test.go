package qqbotapi

import (
	"strings"
	"testing"
)

func TestChunksCodeFenceAndTable(t *testing.T) {
	code := "```go\n" + strings.Repeat("fmt.Println(\"hello\")\n", 15) + "```"
	chunks := Chunks(code, 120)
	if len(chunks) < 2 {
		t.Fatalf("expected split into multiple chunks, got %d", len(chunks))
	}
	for i, ch := range chunks {
		if strings.Count(ch, "```")%2 != 0 {
			t.Fatalf("chunk %d has unbalanced code fence:\n%s", i, ch)
		}
	}
	if !strings.HasPrefix(chunks[1], "```go\n") {
		t.Fatalf("expected reopened go fence, got %q", chunks[1][:20])
	}

	table := "Intro line\n\n| A | B |\n| --- | --- |\n| 1 | 2 |\n| 3 | 4 |"
	tchunks := Chunks(table, 35)
	if len(tchunks) < 2 {
		t.Fatalf("expected table to be split cleanly away from intro")
	}
	if !strings.Contains(tchunks[0], "Intro line") {
		t.Fatalf("expected intro in first chunk: %q", tchunks[0])
	}

	// Inline triple backticks in prose must not be miscounted as an open fence.
	inline := "Use ``` in markdown prose.\n" + strings.Repeat("word ", 30)
	ichunks := Chunks(inline, 60)
	if len(ichunks) < 2 {
		t.Fatalf("expected inline prose split")
	}
	if strings.HasPrefix(ichunks[1], "```") {
		t.Fatalf("inline backticks must not reopen a code fence: %q", ichunks[1])
	}
}
