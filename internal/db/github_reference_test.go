package db

import "testing"

func TestGitHubReferenceMatching(t *testing.T) {
	for _, tc := range []struct {
		name, query, content string
		want                 bool
	}{
		{
			name:    "shorthand",
			query:   "example/repo#30",
			content: "Please see example/repo#30 for the fix.",
			want:    true,
		},
		{
			name:    "quoted shorthand",
			query:   `"example/repo#30"`,
			content: "Please see example/repo#30 for the fix.",
			want:    true,
		},
		{
			name:    "issue URL",
			query:   "example/repo#30",
			content: "https://github.com/example/repo/issues/30",
			want:    true,
		},
		{
			name:    "pull URL",
			query:   "example/repo#30",
			content: "https://github.com/example/repo/pull/30",
			want:    true,
		},
		{name: "foreign URL shorthand", query: "example/repo#30", content: "https://other.test/example/repo#30", want: false},
		{name: "foreign URL github path", query: "example/repo#30", content: "https://other.test/github.com/example/repo/issues/30", want: false},
		{name: "emphasis", query: "example/repo#30", content: "_example/repo#30_", want: true},
		{name: "longer owner", query: "example/repo#30", content: "other_example/repo#30", want: false},
		{name: "comment query", query: "https://github.com/example/repo/issues/30#issuecomment-123", content: "example/repo#30", want: true},
		{name: "query parameters", query: "https://github.com/example/repo/pull/30?x=1", content: "example/repo#30", want: true},
		{
			name:    "numeric prefix",
			query:   "example/repo#30",
			content: "example/repo#300",
			want:    false,
		},
		{
			name:    "different issue",
			query:   "example/repo#30",
			content: "https://github.com/example/repo/issues/3",
			want:    false,
		},
		{
			name:    "natural language",
			query:   "find example/repo#30",
			content: "Please see example/repo#30 for the fix.",
			want:    false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			match, ok := GitHubReferenceMatcher(tc.query)
			got := ok && match(tc.content)
			if got != tc.want {
				t.Fatalf("GitHubReferenceMatcher(%q)(%q) = %t, want %t",
					tc.query, tc.content, got, tc.want)
			}
		})
	}
}
