package db

import (
	"regexp"
	"strings"
)

// githubReference identifies a repository issue or pull request in one of
// the forms users commonly put in a transcript.
type githubReference struct {
	short *regexp.Regexp
	url   *regexp.Regexp
}

var githubReferenceQuery = regexp.MustCompile(
	`(?i)^(?:([a-z0-9_.-]+)/([a-z0-9_.-]+)#([1-9][0-9]*)|` +
		`(?:https?://)?(?:www\.)?github\.com/([a-z0-9_.-]+)/([a-z0-9_.-]+)/(?:issues|pull)/([1-9][0-9]*)/?)$`,
)

// IsGitHubReferenceQuery reports whether query is exactly one GitHub issue or
// pull-request reference, rather than a natural-language query containing one.
func IsGitHubReferenceQuery(query string) bool {
	_, ok := parseGitHubReference(query)
	return ok
}

// GitHubReferenceMatcher returns a complete-reference predicate for query.
// Callers checking several message bodies should keep the returned predicate
// instead of parsing and compiling the query once per body.
func GitHubReferenceMatcher(query string) (func(string) bool, bool) {
	ref, ok := parseGitHubReference(query)
	if !ok {
		return nil, false
	}
	return ref.matches, true
}

func parseGitHubReference(query string) (githubReference, bool) {
	query = strings.TrimSpace(query)
	if unquoted, ok := unquoteContentSearch(query); ok {
		query = unquoted
	}
	match := githubReferenceQuery.FindStringSubmatch(query)
	if match == nil {
		return githubReference{}, false
	}
	owner, repo, number := match[1], match[2], match[3]
	if owner == "" {
		owner, repo, number = match[4], match[5], match[6]
	}
	quotedOwner := regexp.QuoteMeta(owner)
	quotedRepo := regexp.QuoteMeta(repo)
	quotedNumber := regexp.QuoteMeta(number)
	// The leading boundary keeps a longer owner or repository name from
	// becoming a false positive. A URL's slash is a valid boundary, so this
	// also finds shorthand references embedded in Markdown links.
	const boundary = `(?:^|[^a-z0-9_.-])`
	const end = `(?:$|[^a-z0-9])`
	ref := githubReference{
		short: regexp.MustCompile(
			`(?i)` + boundary + quotedOwner + `/` + quotedRepo + `#` + quotedNumber + end,
		),
		url: regexp.MustCompile(
			`(?i)` + boundary + `(?:https?://)?(?:www\.)?github\.com/` +
				quotedOwner + `/` + quotedRepo + `/(?:issues|pull)/` + quotedNumber + end,
		),
	}
	return ref, true
}

func (r githubReference) matches(content string) bool {
	return r.short.MatchString(content) || r.url.MatchString(content)
}
