package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParsePeers_TrimsAndFiltersEmpty(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{"single", "localhost:8081", []string{"localhost:8081"}},
		{"multiple", "a:1,b:2,c:3", []string{"a:1", "b:2", "c:3"}},
		{"whitespace", "  a:1 ,  b:2  ,c:3", []string{"a:1", "b:2", "c:3"}},
		{"trailing comma", "a:1,b:2,", []string{"a:1", "b:2"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, parsePeers(tc.in))
		})
	}
}

func TestParsePeers_EmptyInputs(t *testing.T) {
	// Empty or separator-only input should result in no valid peers.
	assert.Empty(t, parsePeers(""))
	assert.Empty(t, parsePeers(",,,"))
}

func TestAppendSelf_AppendsSelfID(t *testing.T) {
	got := appendSelf([]string{"a", "b"}, "me")
	assert.Equal(t, []string{"a", "b", "me"}, got)
}

func TestAppendSelf_EmptyPeerList(t *testing.T) {
	got := appendSelf(nil, "me")
	assert.Equal(t, []string{"me"}, got)
}
