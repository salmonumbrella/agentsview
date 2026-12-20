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
