package main

import (
	"strings"
	"testing"
)

func TestLinkifyText(t *testing.T) {
	got := string(linkifyText("Read https://example.com/news?id=1. More at www.example.org."))
	if !strings.Contains(got, `href="https://example.com/news?id=1" target="_blank" rel="noopener noreferrer"`) {
		t.Fatalf("https URL was not linkified correctly: %s", got)
	}
	if !strings.Contains(got, `href="https://www.example.org" target="_blank" rel="noopener noreferrer"`) {
		t.Fatalf("www URL was not linkified correctly: %s", got)
	}
	if strings.Contains(got, `href="https://example.com/news?id=1."`) {
		t.Fatalf("trailing punctuation was included in href: %s", got)
	}
}

func TestLinkifyTextEscapesHTML(t *testing.T) {
	got := string(linkifyText(`<script>alert(1)</script> https://example.com?a=<x>`))
	if strings.Contains(got, "<script>") {
		t.Fatalf("script tag was not escaped: %s", got)
	}
	if !strings.Contains(got, "&lt;script&gt;alert(1)&lt;/script&gt;") {
		t.Fatalf("escaped script text missing: %s", got)
	}
}
