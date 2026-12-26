package qqbotapi

import (
	"strings"
	"unicode/utf8"
)

// DefaultChunkLimit is the default max bytes per QQ Bot message chunk.
const DefaultChunkLimit = 4500

// Chunks splits markdown text into chunks of at most maxBytes bytes, preferring
// paragraph and line breaks, keeping fenced code blocks intact (re-opening
// fences across boundaries when split), and never cutting inside a UTF-8 rune
// or a markdown table row.
func Chunks(text string, maxBytes int) []string {
	if maxBytes <= 0 {
		maxBytes = DefaultChunkLimit
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	var out []string
	for len(text) > maxBytes {
		cut := strings.LastIndex(text[:maxBytes], "\n\n")
		if cut < maxBytes/2 {
			cut = findSafeLineBreak(text[:maxBytes])
		}
		if cut < maxBytes/2 {
			cut = strings.LastIndexByte(text[:maxBytes], '\n')
		}
		if cut < maxBytes/2 {
			cut = maxBytes
			for cut > 0 && !utf8.RuneStart(text[cut]) {
				cut--
			}
			if cut == 0 {
				_, size := utf8.DecodeRuneInString(text)
				cut = size
			}
		}
		head := strings.TrimRight(text[:cut], "\n ")
		if open, fenceLang := openFenceState(head); open {
			// Ensure we leave room for closing fence when possible.
			reopen := "```" + fenceLang + "\n"
			if len(reopen) >= maxBytes {
				reopen = "```\n"
			}
			head += "\n```"
			text = reopen + strings.TrimLeft(text[cut:], "\n")
			if len(text) <= len(reopen) {
				if head != "" {
					out = append(out, head)
				}
				break
			}
		} else {
			text = strings.TrimLeft(text[cut:], "\n")
		}
		if head != "" {
			out = append(out, head)
		}
	}
	if text != "" {
		out = append(out, text)
	}
	return out
}

func findSafeLineBreak(window string) int {
	lines := strings.Split(window, "\n")
	if len(lines) <= 1 {
		return -1
	}
	// Walk backwards looking for a line boundary that doesn't split a table block.
	pos := len(window)
	for i := len(lines) - 1; i > 0; i-- {
		pos -= len(lines[i]) + 1
		prevTable := isTableLine(lines[i-1])
		currTable := isTableLine(lines[i])
		if !prevTable || !currTable {
			return pos
		}
	}
	return -1
}

func isTableLine(line string) bool {
	t := strings.TrimSpace(line)
	return strings.HasPrefix(t, "|") && strings.HasSuffix(t, "|")
}

func openFenceState(head string) (bool, string) {
	lang := ""
	open := false
	for _, line := range strings.Split(head, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "```") {
			if !open {
				open = true
				lang = strings.TrimSpace(strings.TrimPrefix(t, "```"))
			} else {
				open = false
				lang = ""
			}
		}
	}
	return open, lang
}
