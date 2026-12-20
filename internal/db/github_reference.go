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
		`(?:https?://)?(?:www\.)?github\.com/([a-z0-9_.-]+)/([a-z0-9_.-]+)/(?:issues|pull)/([1-9][0-9]*)/?(?:[?#][^\s]*)?)$`,
)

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
	const end = `(?:$|[^a-z0-9])`
	ref := githubReference{
		short: regexp.MustCompile(
			`(?i)` + quotedOwner + `/` + quotedRepo + `#` + quotedNumber + end,
		),
		url: regexp.MustCompile(
			`(?i)` + `(?:https?://)?(?:www\.)?github\.com/` +
				quotedOwner + `/` + quotedRepo + `/(?:issues|pull)/` + quotedNumber + end,
		),
	}
	return ref, true
}

func (r githubReference) matches(content string) bool {
	for _, re := range []*regexp.Regexp{r.short, r.url} {
		for _, loc := range re.FindAllStringIndex(content, -1) {
			start := loc[0]
			if start == 0 {
				return true
			}
			c := content[start-1]
			// An underscore can open Markdown emphasis, but not extend an owner or URL path.
			if c == '_' && (start == 1 || (!referenceNameByte(content[start-2]) && content[start-2] != '/')) {
				return true
			}
			if !referenceNameByte(c) && c != '/' {
				return true
			}
		}
	}
	return false
}

func referenceNameByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-'
}
