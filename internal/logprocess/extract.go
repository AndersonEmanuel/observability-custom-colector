package logprocess

import (
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strconv"
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

// Parser formats, a fixed vocabulary for metrics and profiles.
const (
	formatJSON      = "json"
	formatLogfmt    = "logfmt"
	formatRegex     = "regex"
	formatTimestamp = "timestamp"
)

// maxLogfmtPairs bounds the pairs read from one record.
const maxLogfmtPairs = 256

type parser interface {
	format() string
	// sourceIndex is the field the parser reads, or -1 for the body.
	sourceIndex() int
	dropMalformed() bool
	// parse sets the fields it finds and reports false when the input is malformed.
	parse(text string, values *fieldValues) bool
}

// newParsers returns the configured parsers in an order where each one runs after the parser that
// produces its source; the settings refuse cycles.
func newParsers(settings config.LogsProcessing, fields fieldSet) []parser {
	var pending []parser
	if len(settings.JSON.Fields) > 0 {
		pending = append(pending, newJSONParser(settings.JSON, fields))
	}
	if len(settings.Logfmt.Fields) > 0 {
		pending = append(pending, newLogfmtParser(settings.Logfmt, fields))
	}
	if settings.Regex.Expression != nil {
		pending = append(pending, &regexParser{settings.Regex.Expression, fields.sourceIndex(settings.Regex.Source), fields, regexGroups(settings.Regex.Expression, fields)})
	}
	produced := make([]bool, len(fields.names))
	var ordered []parser
	for len(pending) > 0 {
		progress := false
		for index := 0; index < len(pending); index++ {
			candidate := pending[index]
			if source := candidate.sourceIndex(); source >= 0 && !produced[source] {
				continue
			}
			ordered = append(ordered, candidate)
			for field, name := range fields.names {
				if producedBy(settings, name) == candidate.format() {
					produced[field] = true
				}
			}
			pending = append(pending[:index], pending[index+1:]...)
			index--
			progress = true
		}
		if !progress { // only with settings that config.Load refuses
			return append(ordered, pending...)
		}
	}
	return ordered
}

func producedBy(settings config.LogsProcessing, name string) string {
	for _, mapping := range settings.JSON.Fields {
		if mapping.Name == name {
			return formatJSON
		}
	}
	for _, mapping := range settings.Logfmt.Fields {
		if mapping.Name == name {
			return formatLogfmt
		}
	}
	return formatRegex
}

// jsonParser reads the fields of a JSON object, like Alloy's stage.json with plain paths instead of
// JMESPath. Scalars keep their JSON text (numbers are not rounded); objects and arrays are not
// extracted.
type jsonParser struct {
	settings config.JSONExtraction
	fields   fieldSet
	source   int
	// targets maps a path to the fields that receive it; prefixes holds every proper prefix, so
	// that the walk builds paths only where a field can be.
	targets  map[string][]int
	prefixes map[string]bool
}

func newJSONParser(settings config.JSONExtraction, fields fieldSet) *jsonParser {
	result := &jsonParser{settings: settings, fields: fields, source: fields.sourceIndex(settings.Source), targets: map[string][]int{}, prefixes: map[string]bool{}}
	for _, mapping := range settings.Fields {
		result.targets[mapping.Source] = append(result.targets[mapping.Source], fields.index[mapping.Name])
		for index := strings.IndexByte(mapping.Source, '.'); index >= 0; {
			result.prefixes[mapping.Source[:index]] = true
			next := strings.IndexByte(mapping.Source[index+1:], '.')
			if next < 0 {
				break
			}
			index += next + 1
		}
	}
	return result
}

func (parser *jsonParser) format() string       { return formatJSON }
func (parser *jsonParser) sourceIndex() int     { return parser.source }
func (parser *jsonParser) dropMalformed() bool  { return parser.settings.DropMalformed }
func (parser *regexParser) dropMalformed() bool { return false }

var errJSONLimit = errors.New("json limit")

func (parser *jsonParser) parse(text string, values *fieldValues) bool {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "{") {
		return false
	}
	decoder := json.NewDecoder(strings.NewReader(trimmed))
	decoder.UseNumber()
	walk := jsonWalk{parser: parser, decoder: decoder, values: values, budget: parser.settings.MaxFields}
	if walk.value("", true, 0) != nil {
		return false
	}
	_, err := decoder.Token()
	return errors.Is(err, io.EOF) // trailing text makes the document malformed
}

type jsonWalk struct {
	parser  *jsonParser
	decoder *json.Decoder
	values  *fieldValues
	budget  int
}

// value reads one JSON value at path; addressable is false inside arrays and outside the paths
// of any field.
func (walk *jsonWalk) value(path string, addressable bool, depth int) error {
	token, err := walk.decoder.Token()
	if err != nil {
		return err
	}
	delimiter, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		if addressable {
			walk.setScalar(path, token)
		}
		return nil
	}
	if depth >= walk.parser.settings.MaxDepth {
		return errJSONLimit
	}
	for walk.decoder.More() {
		if walk.budget--; walk.budget < 0 {
			return errJSONLimit
		}
		childPath, childAddressable := "", false
		if delimiter == '{' {
			keyToken, err := walk.decoder.Token()
			if err != nil {
				return err
			}
			key, _ := keyToken.(string)
			if addressable && key != "" && !strings.Contains(key, ".") && (path == "" || walk.parser.prefixes[path]) {
				childPath = key
				if path != "" {
					childPath = path + "." + key
				}
				childAddressable = true
			}
		}
		if err := walk.value(childPath, childAddressable, depth+1); err != nil {
			return err
		}
	}
	_, err = walk.decoder.Token() // the closing delimiter
	return err
}

func (walk *jsonWalk) setScalar(path string, token json.Token) {
	targets := walk.parser.targets[path]
	if len(targets) == 0 {
		return
	}
	var text string
	switch value := token.(type) {
	case string:
		text = value
	case json.Number:
		text = value.String()
	case bool:
		text = strconv.FormatBool(value)
	default: // null is no value
		return
	}
	for _, index := range targets {
		walk.values.set(walk.parser.fields, index, text)
	}
}

// logfmtParser reads key=value pairs with quoted values and escapes, like Alloy's stage.logfmt.
// Fields decoded before a malformed pair are kept.
type logfmtParser struct {
	settings config.LogfmtExtraction
	fields   fieldSet
	source   int
	targets  map[string][]int
}

func newLogfmtParser(settings config.LogfmtExtraction, fields fieldSet) *logfmtParser {
	result := &logfmtParser{settings: settings, fields: fields, source: fields.sourceIndex(settings.Source), targets: map[string][]int{}}
	for _, mapping := range settings.Fields {
		result.targets[mapping.Source] = append(result.targets[mapping.Source], fields.index[mapping.Name])
	}
	return result
}

func (parser *logfmtParser) format() string      { return formatLogfmt }
func (parser *logfmtParser) sourceIndex() int    { return parser.source }
func (parser *logfmtParser) dropMalformed() bool { return false }

func (parser *logfmtParser) parse(text string, values *fieldValues) bool {
	position := 0
	for pairs := 0; pairs < maxLogfmtPairs; pairs++ {
		for position < len(text) && isLogfmtSpace(text[position]) {
			position++
		}
		if position >= len(text) {
			return true
		}
		start := position
		for position < len(text) && !isLogfmtSpace(text[position]) && text[position] != '=' {
			position++
		}
		key := text[start:position]
		value := ""
		if position < len(text) && text[position] == '=' {
			position++
			if position < len(text) && text[position] == '"' {
				end := quotedEnd(text, position)
				if end < 0 {
					return false
				}
				unquoted, err := strconv.Unquote(text[position:end])
				if err != nil {
					return false
				}
				value, position = unquoted, end
			} else {
				start = position
				for position < len(text) && !isLogfmtSpace(text[position]) {
					position++
				}
				value = text[start:position]
			}
		}
		if key == "" {
			return false
		}
		for _, index := range parser.targets[key] {
			values.set(parser.fields, index, value)
		}
	}
	return true
}

func isLogfmtSpace(character byte) bool {
	return character == ' ' || character == '\t' || character == '\n' || character == '\r'
}

// quotedEnd returns the index after the closing quote of the string that opens at start, or -1.
func quotedEnd(text string, start int) int {
	for position := start + 1; position < len(text); position++ {
		switch text[position] {
		case '\\':
			position++
		case '"':
			return position + 1
		}
	}
	return -1
}

// regexParser reads the named groups of the first match, like Alloy's stage.regex.
type regexParser struct {
	expression *regexp.Regexp
	source     int
	fields     fieldSet
	// groups maps each group number to a field index, or -1 for an unnamed group.
	groups []int
}

func regexGroups(expression *regexp.Regexp, fields fieldSet) []int {
	names := expression.SubexpNames()
	groups := make([]int, len(names))
	for number, name := range names {
		groups[number] = -1
		if index, ok := fields.index[name]; ok && number > 0 {
			groups[number] = index
		}
	}
	return groups
}

func (parser *regexParser) format() string   { return formatRegex }
func (parser *regexParser) sourceIndex() int { return parser.source }

func (parser *regexParser) parse(text string, values *fieldValues) bool {
	match := parser.expression.FindStringSubmatchIndex(text)
	if match == nil {
		return false
	}
	for number, index := range parser.groups {
		if index >= 0 && match[2*number] >= 0 {
			values.set(parser.fields, index, text[match[2*number]:match[2*number+1]])
		}
	}
	return true
}
