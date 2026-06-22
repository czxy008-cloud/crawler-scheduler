package pipeline

import (
	"bytes"
	"encoding/json"
	"fmt"
	htmlutil "html"
	"io"
	"net/url"
	"regexp"
	"strings"
	"time"

	"crawler-scheduler/internal/models"

	"golang.org/x/net/html"
)

type ExtractedData struct {
	Title       string
	Content     string
	PublishTime *time.Time
	Author      string
	Source      string
	Tags        []string
	RawFields   map[string]string
}

type Cleaner interface {
	Clean(html string) string
}

type Extractor interface {
	Extract(html string, rules map[string]string) (*ExtractedData, error)
}

type Mapper interface {
	Map(data *ExtractedData, mapping map[string]string) map[string]interface{}
}

type Pipeline struct {
	cleaners    []Cleaner
	extractor   Extractor
	mapper      Mapper
	urlPattern  *regexp.Regexp
	baseURL     string
}

type HTMLCleaner struct{}
type RegexExtractor struct{}
type FieldMapper struct{}

func NewPipeline(urlPattern string, baseURL string) (*Pipeline, error) {
	var compiledPattern *regexp.Regexp
	if urlPattern != "" {
		var err error
		compiledPattern, err = regexp.Compile(urlPattern)
		if err != nil {
			return nil, fmt.Errorf("invalid url pattern: %w", err)
		}
	}

	return &Pipeline{
		cleaners:   []Cleaner{&HTMLCleaner{}},
		extractor:  &RegexExtractor{},
		mapper:     &FieldMapper{},
		urlPattern: compiledPattern,
		baseURL:    baseURL,
	}, nil
}

func (p *Pipeline) Process(rawHTML string, rules models.StringMap, fieldMapping models.StringMap) (*ExtractedData, map[string]interface{}, error) {
	cleanedHTML := rawHTML
	for _, cleaner := range p.cleaners {
		cleanedHTML = cleaner.Clean(cleanedHTML)
	}

	extracted, err := p.extractor.Extract(cleanedHTML, rules)
	if err != nil {
		return nil, nil, fmt.Errorf("extract failed: %w", err)
	}

	mappedData := p.mapper.Map(extracted, fieldMapping)

	return extracted, mappedData, nil
}

func (p *Pipeline) ExtractLinks(htmlContent string) ([]string, error) {
	if p.urlPattern == nil {
		return nil, nil
	}

	doc, err := html.Parse(strings.NewReader(htmlContent))
	if err != nil {
		return nil, fmt.Errorf("parse html failed: %w", err)
	}

	var links []string
	seen := make(map[string]bool)

	var traverse func(*html.Node)
	traverse = func(n *html.Node) {
		if n.Type == html.ElementNode && n.Data == "a" {
			for _, attr := range n.Attr {
				if attr.Key == "href" {
					link := p.resolveURL(attr.Val)
					if link != "" && p.urlPattern.MatchString(link) && !seen[link] {
						seen[link] = true
						links = append(links, link)
					}
					break
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			traverse(c)
		}
	}

	traverse(doc)
	return links, nil
}

func (p *Pipeline) resolveURL(href string) string {
	if strings.HasPrefix(href, "http://") || strings.HasPrefix(href, "https://") {
		return href
	}

	if p.baseURL == "" {
		return ""
	}

	base, err := url.Parse(p.baseURL)
	if err != nil {
		return ""
	}

	relative, err := url.Parse(href)
	if err != nil {
		return ""
	}

	return base.ResolveReference(relative).String()
}

func (c *HTMLCleaner) Clean(rawHTML string) string {
	cleaned := htmlutil.UnescapeString(rawHTML)

	cleaned = strings.ReplaceAll(cleaned, "\r\n", "\n")
	cleaned = strings.ReplaceAll(cleaned, "\r", "\n")

	lines := strings.Split(cleaned, "\n")
	var trimmedLines []string
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			trimmedLines = append(trimmedLines, trimmed)
		}
	}
	cleaned = strings.Join(trimmedLines, "\n")

	scriptRe := regexp.MustCompile(`(?s)<script[^>]*>.*?</script>`)
	cleaned = scriptRe.ReplaceAllString(cleaned, "")

	styleRe := regexp.MustCompile(`(?s)<style[^>]*>.*?</style>`)
	cleaned = styleRe.ReplaceAllString(cleaned, "")

	return cleaned
}

func (e *RegexExtractor) Extract(cleanedHTML string, rules map[string]string) (*ExtractedData, error) {
	data := &ExtractedData{
		RawFields: make(map[string]string),
	}

	if len(rules) == 0 {
		data.Title = extractMetaTitle(cleanedHTML)
		data.Content = extractTextContent(cleanedHTML)
		return data, nil
	}

	for field, pattern := range rules {
		if pattern == "" {
			continue
		}

		re, err := regexp.Compile(pattern)
		if err != nil {
			continue
		}

		match := re.FindStringSubmatch(cleanedHTML)
		if len(match) > 1 {
			value := strings.TrimSpace(match[1])
			data.RawFields[field] = value

			switch field {
			case "title":
				data.Title = value
			case "content":
				data.Content = stripHTMLTags(value)
			case "author":
				data.Author = value
			case "source":
				data.Source = value
			case "publish_time", "publishTime", "date":
				if t, err := parseDateTime(value); err == nil {
					data.PublishTime = &t
				}
			case "tags":
				data.Tags = parseTags(value)
			}
		}
	}

	return data, nil
}

func (m *FieldMapper) Map(data *ExtractedData, mapping map[string]string) map[string]interface{} {
	result := make(map[string]interface{})

	sourceMap := map[string]interface{}{
		"title":        data.Title,
		"content":      data.Content,
		"author":       data.Author,
		"source":       data.Source,
		"publish_time": data.PublishTime,
		"tags":         data.Tags,
	}

	for srcField, dstField := range mapping {
		if val, ok := sourceMap[srcField]; ok {
			result[dstField] = val
		}
		if val, ok := data.RawFields[srcField]; ok {
			result[dstField] = val
		}
	}

	if len(result) == 0 {
		jsonData, _ := json.Marshal(data.RawFields)
		_ = json.Unmarshal(jsonData, &result)
	}

	return result
}

func extractMetaTitle(htmlStr string) string {
	re := regexp.MustCompile(`(?s)<title[^>]*>(.*?)</title>`)
	match := re.FindStringSubmatch(htmlStr)
	if len(match) > 1 {
		return strings.TrimSpace(match[1])
	}
	return ""
}

func extractTextContent(htmlStr string) string {
	doc, err := html.Parse(strings.NewReader(htmlStr))
	if err != nil {
		return ""
	}

	var buf bytes.Buffer
	var extractText func(*html.Node)
	extractText = func(n *html.Node) {
		if n.Type == html.TextNode {
			text := strings.TrimSpace(n.Data)
			if text != "" {
				buf.WriteString(text)
				buf.WriteString(" ")
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			if c.Type == html.ElementNode && (c.Data == "script" || c.Data == "style") {
				continue
			}
			extractText(c)
		}
	}
	extractText(doc)

	return strings.TrimSpace(buf.String())
}

func stripHTMLTags(s string) string {
	re := regexp.MustCompile(`<[^>]+>`)
	return re.ReplaceAllString(s, "")
}

func parseDateTime(s string) (time.Time, error) {
	formats := []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
		"2006/01/02 15:04:05",
		"2006/01/02",
		"Jan 2, 2006 15:04:05",
		"January 2, 2006",
		"2006年01月02日 15:04",
		"2006年01月02日",
		time.RFC3339,
		time.RFC1123,
	}

	for _, format := range formats {
		if t, err := time.ParseInLocation(format, s, time.Local); err == nil {
			return t, nil
		}
	}

	return time.Time{}, fmt.Errorf("unable to parse datetime: %s", s)
}

func parseTags(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}

	var tags []string
	if strings.Contains(s, ",") {
		for _, tag := range strings.Split(s, ",") {
			if trimmed := strings.TrimSpace(tag); trimmed != "" {
				tags = append(tags, trimmed)
			}
		}
	} else if strings.Contains(s, "，") {
		for _, tag := range strings.Split(s, "，") {
			if trimmed := strings.TrimSpace(tag); trimmed != "" {
				tags = append(tags, trimmed)
			}
		}
	} else {
		re := regexp.MustCompile(`#([^#\s]+)`)
		matches := re.FindAllStringSubmatch(s, -1)
		for _, match := range matches {
			if len(match) > 1 {
				tags = append(tags, match[1])
			}
		}
		if len(tags) == 0 {
			tags = append(tags, s)
		}
	}

	return tags
}

func (e *ExtractedData) ToCrawlRecord(taskID uint64, url string) *models.CrawlRecord {
	record := models.NewCrawlRecord(taskID, url)
	record.Title = e.Title
	record.Content = e.Content
	record.Author = e.Author
	record.Source = e.Source
	record.PublishTime = e.PublishTime

	if len(e.Tags) > 0 {
		record.Tags = strings.Join(e.Tags, ",")
	}

	if len(e.RawFields) > 0 {
		structuredData := make(models.StringMap)
		for k, v := range e.RawFields {
			structuredData[k] = v
		}
		record.StructuredData = structuredData
	}

	return record
}

func PrettyJSON(v interface{}) string {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(data)
}

func StripHTML(reader io.Reader) (string, error) {
	doc, err := html.Parse(reader)
	if err != nil {
		return "", err
	}

	var buf bytes.Buffer
	var extract func(*html.Node)
	extract = func(n *html.Node) {
		if n.Type == html.TextNode {
			text := strings.TrimSpace(n.Data)
			if text != "" {
				buf.WriteString(text)
				buf.WriteString(" ")
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			if c.Type == html.ElementNode && (c.Data == "script" || c.Data == "style") {
				continue
			}
			extract(c)
		}
	}
	extract(doc)

	return strings.TrimSpace(buf.String()), nil
}
