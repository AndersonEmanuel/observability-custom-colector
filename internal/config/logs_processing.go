package config

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // named time zones in an image without a zone database
	"unicode/utf8"
)

// Bounds of the log processing settings. Every pattern, list and value has one.
const (
	logsProcessingPrefix       = "COLLECTOR_LOGS_"
	maxProcessingValueBytes    = 4096
	maxProcessingExpression    = 512
	maxProcessingCaptureGroups = 32
	maxProcessingListItems     = 32
	maxDropRuleIndexes         = 4
	maxRedactionIndexes        = 4
	maxProfileIndexes          = 4
	maxTimestampFormats        = 8
)

// FieldMapping names an extracted field and where it comes from: a JSON path such as
// "request.id", or a logfmt key.
type FieldMapping struct {
	Name, Source string
}

// JSONExtraction reads fields of a JSON document, like Alloy's stage.json.
type JSONExtraction struct {
	Fields        []FieldMapping
	Source        string
	DropMalformed bool
	MaxDepth      int
	MaxFields     int
}

// LogfmtExtraction reads key=value pairs, like Alloy's stage.logfmt.
type LogfmtExtraction struct {
	Fields []FieldMapping
	Source string
}

// RegexExtraction reads the named groups of an RE2 expression, like Alloy's stage.regex.
type RegexExtraction struct {
	Expression *regexp.Regexp
	Source     string
}

// LevelSettings decide the severity of a record.
type LevelSettings struct {
	Fields        []string
	NumericFormat string
	KeepUnknown   bool
}

// TimestampSettings read the time of a record from an extracted field, like Alloy's
// stage.timestamp.
type TimestampSettings struct {
	Source            string
	Formats           []string
	Location          *time.Location
	ActionOnFailure   string
	ActionOnDuplicate string
}

// DropRule drops a record when every condition it has holds, like one Alloy stage.drop.
type DropRule struct {
	Expression *regexp.Regexp
	Sources    []string
	Separator  string
	OlderThan  time.Duration
	LongerThan int
}

// RateLimit is a token bucket, like Alloy's stage.limit.
type RateLimit struct {
	Rate              float64
	Burst             int
	Drop              bool
	ByLabelName       string
	MaxDistinctLabels int
}

// Sampling keeps a fraction of the records, like Alloy's stage.sampling.
type Sampling struct {
	Rate             float64
	KeepMinimumLevel string
}

// Replacement replaces every match of an expression with a literal value.
type Replacement struct {
	Expression *regexp.Regexp
	Value      string
}

// LuhnMasking replaces numbers that pass the Luhn check, like Alloy's stage.luhn.
type LuhnMasking struct {
	MinimumLength int
	Delimiters    string
	Replacement   string
}

// LogsProfile changes the processing of the containers it selects, chosen from trusted inventory.
type LogsProfile struct {
	Namespace, Workload, Container string
	Format, OutputSource, Action   string
}

// LogsProcessing is the fixed processing of container log records. The zero value does nothing
// beyond the mandatory cleaning, severity consistency and masking.
type LogsProcessing struct {
	StaticAttributes []FieldMapping
	Attributes       []FieldMapping
	JSON             JSONExtraction
	Logfmt           LogfmtExtraction
	Regex            RegexExtraction
	Level            LevelSettings
	Timestamp        TimestampSettings
	OutputSource     string
	DropRules        []DropRule
	Limit            *RateLimit
	Sampling         *Sampling
	Redactions       []*regexp.Regexp
	Replace          *Replacement
	Luhn             *LuhnMasking
	Profiles         []LogsProfile
}

var (
	logsProcessingNames = processingNames()
	extractedFieldName  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.-]{0,63}$`)
	jsonPathSegment     = regexp.MustCompile(`^[A-Za-z0-9_@$-]{1,64}$`)
	logfmtKey           = regexp.MustCompile(`^[^\s="]{1,64}$`)
	logLevels           = []string{"trace", "debug", "info", "warn", "error", "fatal"}
	trustedLabelNames   = []string{"namespace", "workload", "pod", "container"}
	namedTimeFormats    = []string{"ANSIC", "UnixDate", "RubyDate", "RFC822", "RFC822Z", "RFC850", "RFC1123", "RFC1123Z", "RFC3339", "RFC3339Nano", "Unix", "UnixMs", "UnixUs", "UnixNs"}
)

// dropPrefix is DROP_ for the unnumbered rule and DROP_<index>_ for the others.
func dropPrefix(index int) string {
	if index < 0 {
		return "DROP_"
	}
	return "DROP_" + strconv.Itoa(index) + "_"
}

var dropProperties = []string{"EXPRESSION", "SOURCE", "VALUE", "SEPARATOR", "OLDER_THAN", "LONGER_THAN"}
var profileProperties = []string{"NAMESPACE", "WORKLOAD", "CONTAINER", "FORMAT", "OUTPUT_SOURCE", "ACTION"}

func processingNames() []string {
	names := []string{
		"STATIC_ATTRIBUTES", "ATTRIBUTES",
		"JSON_FIELDS", "JSON_SOURCE", "JSON_DROP_MALFORMED", "JSON_MAX_DEPTH", "JSON_MAX_FIELDS",
		"LOGFMT_FIELDS", "LOGFMT_SOURCE", "REGEX_EXPRESSION", "REGEX_SOURCE",
		"LEVEL_FIELDS", "LEVEL_NUMERIC_FORMAT", "KEEP_UNKNOWN_LEVEL",
		"TIMESTAMP_SOURCE", "TIMESTAMP_FORMAT", "TIMESTAMP_FALLBACK_FORMATS", "TIMESTAMP_LOCATION",
		"TIMESTAMP_ACTION_ON_FAILURE", "TIMESTAMP_ACTION_ON_DUPLICATE_TIMESTAMP", "OUTPUT_SOURCE",
		"LIMIT_RATE", "LIMIT_BURST", "LIMIT_DROP", "LIMIT_BY_LABEL_NAME", "LIMIT_MAX_DISTINCT_LABELS",
		"SAMPLING_RATE", "SAMPLING_KEEP_MIN_LEVEL", "REPLACE_EXPRESSION", "REPLACE_VALUE",
		"LUHN_ENABLED", "LUHN_MIN_LENGTH", "LUHN_DELIMITERS", "LUHN_REPLACEMENT",
	}
	for index := -1; index < maxDropRuleIndexes; index++ {
		for _, property := range dropProperties {
			names = append(names, dropPrefix(index)+property)
		}
	}
	for index := 0; index < maxRedactionIndexes; index++ {
		names = append(names, "REDACT_"+strconv.Itoa(index)+"_EXPRESSION")
	}
	for index := 0; index < maxProfileIndexes; index++ {
		for _, property := range profileProperties {
			names = append(names, "PROFILE_"+strconv.Itoa(index)+"_"+property)
		}
	}
	return names
}

func init() {
	for _, name := range logsProcessingNames {
		knownNames[logsProcessingPrefix+name] = true
	}
}

// processingReader reads the settings and keeps the first error, which names its variable.
type processingReader struct {
	values map[string]string
	err    error
}

func (reader *processingReader) fail(name, requirement string) {
	if reader.err == nil {
		reader.err = fmt.Errorf("%s%s %s", logsProcessingPrefix, name, requirement)
	}
}

func (reader *processingReader) has(name string) bool {
	_, ok := reader.values[name]
	return ok
}

func (reader *processingReader) choice(name, fallback string, options ...string) string {
	value, ok := reader.values[name]
	if !ok {
		return fallback
	}
	if !slices.Contains(options, value) {
		reader.fail(name, "must be one of "+strings.Join(options, ", "))
		return fallback
	}
	return value
}

func (reader *processingReader) flag(name string, fallback bool) bool {
	return reader.choice(name, strconv.FormatBool(fallback), "true", "false") == "true"
}

func (reader *processingReader) integer(name string, fallback, low, high int) int {
	raw, ok := reader.values[name]
	if !ok {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < low || value > high {
		reader.fail(name, fmt.Sprintf("must be an integer from %d to %d", low, high))
		return fallback
	}
	return value
}

func (reader *processingReader) fraction(name string, low, high float64, lowIncluded bool) float64 {
	value, err := strconv.ParseFloat(reader.values[name], 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value > high || value < low || !lowIncluded && value == low {
		reader.fail(name, fmt.Sprintf("must be a number from %g to %g", low, high))
		return high
	}
	return value
}

// byteSize reads a size such as 512B, 4KB or 1MB; 1 KB is 1,024 bytes.
func (reader *processingReader) byteSize(name string, high int) int {
	raw := reader.values[name]
	units := map[string]int{"B": 1, "KB": 1 << 10, "MB": 1 << 20}
	digits := strings.TrimRight(raw, "KMB")
	unit, known := units[raw[len(digits):]]
	number, err := strconv.Atoi(digits)
	if err != nil || !known || number <= 0 || number > high/unit {
		reader.fail(name, fmt.Sprintf("must be a size from 1B to %dB, for example 512B or 4KB", high))
		return 0
	}
	return number * unit
}

func (reader *processingReader) duration(name string) time.Duration {
	value, err := time.ParseDuration(reader.values[name])
	if err != nil || value <= 0 || value > 365*24*time.Hour {
		reader.fail(name, "must be a positive duration such as 1h")
		return 0
	}
	return value
}

func (reader *processingReader) expression(name string) *regexp.Regexp {
	raw, ok := reader.values[name]
	if !ok {
		return nil
	}
	if len(raw) > maxProcessingExpression {
		reader.fail(name, fmt.Sprintf("must be at most %d bytes", maxProcessingExpression))
		return nil
	}
	expression, err := regexp.Compile(raw)
	if err != nil || expression.NumSubexp() > maxProcessingCaptureGroups {
		reader.fail(name, fmt.Sprintf("must be an RE2 expression with at most %d groups", maxProcessingCaptureGroups))
		return nil
	}
	return expression
}

func (reader *processingReader) list(name string) []string {
	raw, ok := reader.values[name]
	if !ok {
		return nil
	}
	items := strings.Split(raw, ",")
	if len(items) > maxProcessingListItems {
		reader.fail(name, fmt.Sprintf("must have at most %d items", maxProcessingListItems))
		return nil
	}
	for index, item := range items {
		items[index] = strings.TrimSpace(item)
		if items[index] == "" {
			reader.fail(name, "must not have an empty item")
			return nil
		}
	}
	return items
}

// mappings reads "name=source,name": a missing source is the name itself.
func (reader *processingReader) mappings(name string, validSource func(string) bool) []FieldMapping {
	var result []FieldMapping
	for _, item := range reader.list(name) {
		field, source, found := strings.Cut(item, "=")
		field, source = strings.TrimSpace(field), strings.TrimSpace(source)
		if !found {
			source = field
		}
		if !extractedFieldName.MatchString(field) || !validSource(source) {
			reader.fail(name, "must be a list of name=source with names of letters, digits, _ . or -")
			return nil
		}
		result = append(result, FieldMapping{field, source})
	}
	return result
}

func validJSONPath(maxDepth int) func(string) bool {
	return func(path string) bool {
		segments := strings.Split(path, ".")
		if len(segments) > maxDepth {
			return false
		}
		for _, segment := range segments {
			if !jsonPathSegment.MatchString(segment) {
				return false
			}
		}
		return true
	}
}

// logsProcessing reads the COLLECTOR_LOGS_* processing settings into logs, or refuses them
// when logs are not enabled.
func (environment lookup) logsProcessing(logs *Logs) error {
	reader := processingReader{values: map[string]string{}}
	for _, name := range logsProcessingNames {
		value, ok := environment(logsProcessingPrefix + name)
		if !ok {
			continue
		}
		if logs == nil {
			return fmt.Errorf("%s%s has no effect without COLLECTOR_LOGS_ENABLED=true", logsProcessingPrefix, name)
		}
		if len(value) > maxProcessingValueBytes || !utf8.ValidString(value) {
			return fmt.Errorf("%s%s must be UTF-8 of at most %d bytes", logsProcessingPrefix, name, maxProcessingValueBytes)
		}
		// Values, separators and delimiters are literal text, where a space can matter.
		literal := strings.HasSuffix(name, "VALUE") || strings.HasSuffix(name, "SEPARATOR") || name == "LUHN_DELIMITERS"
		if !literal {
			value = strings.TrimSpace(value)
		}
		if value == "" && name != "REPLACE_VALUE" && !strings.HasSuffix(name, "SEPARATOR") {
			continue // an empty variable means the default, as elsewhere in the settings
		}
		reader.values[name] = value
	}
	if logs == nil {
		return nil
	}
	settings := &logs.Processing
	produced := reader.extraction(settings)
	reader.attributes(settings, produced)
	reader.levels(settings, produced)
	reader.timestamp(settings, produced)
	settings.OutputSource = reader.source("OUTPUT_SOURCE", produced)
	reader.dropRules(settings, produced)
	reader.controls(settings)
	reader.masking(settings)
	reader.profiles(settings, produced)
	return reader.err
}

// source reads the name of an extracted field and checks that a parser produces it.
func (reader *processingReader) source(name string, produced map[string]string) string {
	value := reader.values[name]
	if value != "" {
		if _, ok := produced[value]; !ok {
			reader.fail(name, "must name a field of COLLECTOR_LOGS_JSON_FIELDS, COLLECTOR_LOGS_LOGFMT_FIELDS or a group of COLLECTOR_LOGS_REGEX_EXPRESSION")
		}
	}
	return value
}

// extraction reads the three parsers and returns each field with the parser that produces it.
func (reader *processingReader) extraction(settings *LogsProcessing) map[string]string {
	produced := map[string]string{}
	add := func(field, parser, name string) {
		if _, duplicate := produced[field]; duplicate {
			reader.fail(name, "names a field that another parser already produces")
		}
		produced[field] = parser
	}
	settings.JSON.MaxDepth = reader.integer("JSON_MAX_DEPTH", 8, 1, 32)
	settings.JSON.MaxFields = reader.integer("JSON_MAX_FIELDS", 128, 1, 1024)
	settings.JSON.Fields = reader.mappings("JSON_FIELDS", validJSONPath(settings.JSON.MaxDepth))
	settings.JSON.DropMalformed = reader.flag("JSON_DROP_MALFORMED", false)
	for _, mapping := range settings.JSON.Fields {
		add(mapping.Name, "json", "JSON_FIELDS")
	}
	settings.Logfmt.Fields = reader.mappings("LOGFMT_FIELDS", logfmtKey.MatchString)
	for _, mapping := range settings.Logfmt.Fields {
		add(mapping.Name, "logfmt", "LOGFMT_FIELDS")
	}
	settings.Regex.Expression = reader.expression("REGEX_EXPRESSION")
	if expression := settings.Regex.Expression; expression != nil {
		named := 0
		for _, group := range expression.SubexpNames()[1:] {
			if group == "" {
				continue
			}
			named++
			if !extractedFieldName.MatchString(group) {
				reader.fail("REGEX_EXPRESSION", "must have group names of letters, digits, _ . or -")
			}
			add(group, "regex", "REGEX_EXPRESSION")
		}
		if named == 0 {
			reader.fail("REGEX_EXPRESSION", "must have at least one named group such as (?P<status>\\d+)")
		}
	}
	parsers := []struct {
		parser, name string
		configured   bool
		source       *string
	}{
		{"json", "JSON", len(settings.JSON.Fields) > 0, &settings.JSON.Source},
		{"logfmt", "LOGFMT", len(settings.Logfmt.Fields) > 0, &settings.Logfmt.Source},
		{"regex", "REGEX", settings.Regex.Expression != nil, &settings.Regex.Source},
	}
	dependencies := make(map[string]string, len(parsers))
	for _, parser := range parsers {
		name := parser.name + "_SOURCE"
		if !reader.has(name) {
			continue
		}
		if !parser.configured {
			reader.fail(name, "needs the fields or the expression of the same parser")
			continue
		}
		*parser.source = reader.source(name, produced)
		dependencies[parser.parser] = produced[*parser.source]
	}
	// Each parser reads at most one other parser. A valid chain ends at the body
	// before it visits as many dependencies as there are parsers.
	for _, parser := range parsers {
		source := dependencies[parser.parser]
		for range parsers {
			if source == "" {
				break
			}
			if source == parser.parser {
				reader.fail(parser.name+"_SOURCE", "must not form a parser dependency cycle")
				break
			}
			source = dependencies[source]
		}
	}
	if reader.has("JSON_DROP_MALFORMED") && len(settings.JSON.Fields) == 0 {
		reader.fail("JSON_DROP_MALFORMED", "needs COLLECTOR_LOGS_JSON_FIELDS")
	}
	return produced
}

func (reader *processingReader) levels(settings *LogsProcessing, produced map[string]string) {
	settings.Level.Fields = []string{"level", "severity", "lvl"}
	if reader.has("LEVEL_FIELDS") {
		settings.Level.Fields = reader.list("LEVEL_FIELDS")
		for _, field := range settings.Level.Fields {
			if _, ok := produced[field]; !ok {
				reader.fail("LEVEL_FIELDS", "must name fields that a parser produces")
			}
		}
	}
	settings.Level.NumericFormat = reader.choice("LEVEL_NUMERIC_FORMAT", "off", "off", "otlp", "syslog", "pino")
	settings.Level.KeepUnknown = reader.flag("KEEP_UNKNOWN_LEVEL", true)
}

func (reader *processingReader) timestamp(settings *LogsProcessing, produced map[string]string) {
	timestamp := &settings.Timestamp
	timestamp.Source = reader.source("TIMESTAMP_SOURCE", produced)
	if timestamp.Source == "" {
		for _, name := range []string{"TIMESTAMP_FORMAT", "TIMESTAMP_FALLBACK_FORMATS", "TIMESTAMP_LOCATION", "TIMESTAMP_ACTION_ON_FAILURE", "TIMESTAMP_ACTION_ON_DUPLICATE_TIMESTAMP"} {
			if reader.has(name) {
				reader.fail(name, "has no effect without COLLECTOR_LOGS_TIMESTAMP_SOURCE")
			}
		}
		return
	}
	format := reader.values["TIMESTAMP_FORMAT"]
	if format == "" {
		reader.fail("TIMESTAMP_FORMAT", "is required with COLLECTOR_LOGS_TIMESTAMP_SOURCE")
	}
	fallbacks := reader.list("TIMESTAMP_FALLBACK_FORMATS")
	if len(fallbacks) > maxTimestampFormats {
		reader.fail("TIMESTAMP_FALLBACK_FORMATS", fmt.Sprintf("must have at most %d formats", maxTimestampFormats))
	}
	timestamp.Formats = append([]string{format}, fallbacks...)
	for index, layout := range timestamp.Formats {
		if !validTimeFormat(layout) {
			name := "TIMESTAMP_FORMAT"
			if index > 0 {
				name = "TIMESTAMP_FALLBACK_FORMATS"
			}
			reader.fail(name, "must be a Go time layout such as 2006-01-02T15:04:05Z07:00 or a name such as RFC3339 or UnixMs")
		}
	}
	location, err := time.LoadLocation(reader.values["TIMESTAMP_LOCATION"])
	if err != nil {
		reader.fail("TIMESTAMP_LOCATION", "must be an IANA time zone such as America/Sao_Paulo")
		location = time.UTC
	}
	if !reader.has("TIMESTAMP_LOCATION") {
		location = nil
	}
	timestamp.Location = location
	timestamp.ActionOnFailure = reader.choice("TIMESTAMP_ACTION_ON_FAILURE", "fudge", "fudge", "skip")
	timestamp.ActionOnDuplicate = reader.choice("TIMESTAMP_ACTION_ON_DUPLICATE_TIMESTAMP", "fudge", "fudge", "keep")
}

// validTimeFormat accepts a named format or a Go layout with at least a day and an hour.
func validTimeFormat(layout string) bool {
	if slices.Contains(namedTimeFormats, layout) {
		return true
	}
	return len(layout) <= 128 && (strings.Contains(layout, "15") || strings.Contains(layout, "03") || strings.Contains(layout, "3:04"))
}

func (reader *processingReader) dropRules(settings *LogsProcessing, produced map[string]string) {
	for index := -1; index < maxDropRuleIndexes; index++ {
		prefix := dropPrefix(index)
		configured := false
		for _, property := range dropProperties {
			configured = configured || reader.has(prefix+property)
		}
		if !configured {
			continue
		}
		rule := DropRule{Expression: reader.expression(prefix + "EXPRESSION"), Separator: ";"}
		rule.Sources = reader.list(prefix + "SOURCE")
		for _, source := range rule.Sources {
			if _, ok := produced[source]; !ok {
				reader.fail(prefix+"SOURCE", "must name fields that a parser produces")
			}
		}
		if value, ok := reader.values[prefix+"VALUE"]; ok {
			if rule.Expression != nil {
				reader.fail(prefix+"VALUE", "and "+logsProcessingPrefix+prefix+"EXPRESSION must not both be set")
			}
			if len(rule.Sources) == 0 {
				reader.fail(prefix+"VALUE", "needs "+logsProcessingPrefix+prefix+"SOURCE")
			}
			rule.Expression = regexp.MustCompile("^" + regexp.QuoteMeta(value) + "$")
		}
		if separator, ok := reader.values[prefix+"SEPARATOR"]; ok {
			if len(rule.Sources) < 2 || len(separator) > 16 {
				reader.fail(prefix+"SEPARATOR", "needs two or more sources and at most 16 bytes")
			}
			rule.Separator = separator
		}
		if reader.has(prefix + "OLDER_THAN") {
			rule.OlderThan = reader.duration(prefix + "OLDER_THAN")
		}
		if reader.has(prefix + "LONGER_THAN") {
			rule.LongerThan = reader.byteSize(prefix+"LONGER_THAN", 1<<20)
		}
		if rule.Expression == nil && len(rule.Sources) == 0 && rule.OlderThan == 0 && rule.LongerThan == 0 {
			reader.fail(prefix+"EXPRESSION", "or another condition of the same rule is required")
		}
		settings.DropRules = append(settings.DropRules, rule)
	}
}

func (reader *processingReader) controls(settings *LogsProcessing) {
	if reader.has("LIMIT_RATE") || reader.has("LIMIT_BURST") {
		limit := &RateLimit{
			Burst:             reader.integer("LIMIT_BURST", 0, 1, 1_000_000),
			Drop:              reader.flag("LIMIT_DROP", false),
			ByLabelName:       reader.choice("LIMIT_BY_LABEL_NAME", "", trustedLabelNames...),
			MaxDistinctLabels: reader.integer("LIMIT_MAX_DISTINCT_LABELS", 10000, 1, 10000),
		}
		if !reader.has("LIMIT_RATE") || !reader.has("LIMIT_BURST") {
			reader.fail("LIMIT_RATE", "and "+logsProcessingPrefix+"LIMIT_BURST are both required")
		} else {
			limit.Rate = reader.fraction("LIMIT_RATE", 0, 1_000_000, false)
		}
		if limit.ByLabelName != "" && !limit.Drop {
			reader.fail("LIMIT_BY_LABEL_NAME", "needs "+logsProcessingPrefix+"LIMIT_DROP=true, as in Alloy")
		}
		if reader.has("LIMIT_MAX_DISTINCT_LABELS") && limit.ByLabelName == "" {
			reader.fail("LIMIT_MAX_DISTINCT_LABELS", "needs "+logsProcessingPrefix+"LIMIT_BY_LABEL_NAME")
		}
		settings.Limit = limit
	} else {
		for _, name := range []string{"LIMIT_DROP", "LIMIT_BY_LABEL_NAME", "LIMIT_MAX_DISTINCT_LABELS"} {
			if reader.has(name) {
				reader.fail(name, "has no effect without "+logsProcessingPrefix+"LIMIT_RATE")
			}
		}
	}
	if reader.has("SAMPLING_RATE") {
		settings.Sampling = &Sampling{
			Rate:             reader.fraction("SAMPLING_RATE", 0, 1, true),
			KeepMinimumLevel: reader.choice("SAMPLING_KEEP_MIN_LEVEL", "", logLevels...),
		}
	} else if reader.has("SAMPLING_KEEP_MIN_LEVEL") {
		reader.fail("SAMPLING_KEEP_MIN_LEVEL", "has no effect without "+logsProcessingPrefix+"SAMPLING_RATE")
	}
}

func (reader *processingReader) masking(settings *LogsProcessing) {
	for index := 0; index < maxRedactionIndexes; index++ {
		name := "REDACT_" + strconv.Itoa(index) + "_EXPRESSION"
		if expression := reader.expression(name); expression != nil {
			if expression.MatchString("") {
				reader.fail(name, "must not match an empty text")
			}
			settings.Redactions = append(settings.Redactions, expression)
		}
	}
	if expression := reader.expression("REPLACE_EXPRESSION"); expression != nil {
		if expression.MatchString("") {
			reader.fail("REPLACE_EXPRESSION", "must not match an empty text")
		}
		value := reader.values["REPLACE_VALUE"]
		if len(value) > 128 {
			reader.fail("REPLACE_VALUE", "must be at most 128 bytes")
		}
		settings.Replace = &Replacement{Expression: expression, Value: value}
	} else if reader.has("REPLACE_VALUE") {
		reader.fail("REPLACE_VALUE", "has no effect without "+logsProcessingPrefix+"REPLACE_EXPRESSION")
	}
	if reader.flag("LUHN_ENABLED", false) {
		luhn := &LuhnMasking{
			MinimumLength: reader.integer("LUHN_MIN_LENGTH", 13, 2, 64),
			Delimiters:    reader.values["LUHN_DELIMITERS"],
			Replacement:   "**REDACTED**",
		}
		if len(luhn.Delimiters) > 16 || strings.ContainsAny(luhn.Delimiters, "0123456789") || strings.ContainsFunc(luhn.Delimiters, func(character rune) bool { return character >= utf8.RuneSelf }) {
			reader.fail("LUHN_DELIMITERS", "must be at most 16 ASCII characters that are not digits")
		}
		if replacement, ok := reader.values["LUHN_REPLACEMENT"]; ok {
			if len(replacement) > 64 || strings.ContainsAny(replacement, "0123456789") {
				reader.fail("LUHN_REPLACEMENT", "must be at most 64 bytes without digits")
			}
			luhn.Replacement = replacement
		}
		settings.Luhn = luhn
		return
	}
	for _, name := range []string{"LUHN_MIN_LENGTH", "LUHN_DELIMITERS", "LUHN_REPLACEMENT"} {
		if reader.has(name) {
			reader.fail(name, "has no effect without "+logsProcessingPrefix+"LUHN_ENABLED=true")
		}
	}
}

func (reader *processingReader) profiles(settings *LogsProcessing, produced map[string]string) {
	for index := 0; index < maxProfileIndexes; index++ {
		prefix := "PROFILE_" + strconv.Itoa(index) + "_"
		profile := LogsProfile{
			Namespace: reader.values[prefix+"NAMESPACE"], Workload: reader.values[prefix+"WORKLOAD"],
			Container:    reader.values[prefix+"CONTAINER"],
			Format:       reader.choice(prefix+"FORMAT", "", "json", "logfmt", "regex", "plain"),
			OutputSource: reader.source(prefix+"OUTPUT_SOURCE", produced),
			Action:       reader.choice(prefix+"ACTION", "keep", "keep", "drop"),
		}
		configured := false
		for _, property := range profileProperties {
			configured = configured || reader.has(prefix+property)
		}
		if !configured {
			continue
		}
		if profile.Namespace == "" && profile.Workload == "" && profile.Container == "" {
			reader.fail(prefix+"NAMESPACE", "or the workload or container of the same profile is required")
		}
		if profile.Action == "drop" && (profile.Format != "" || profile.OutputSource != "") {
			reader.fail(prefix+"ACTION", "drop allows no format or output source")
		}
		if profile.Action == "keep" && profile.Format == "" && profile.OutputSource == "" {
			reader.fail(prefix+"FORMAT", "or the output source of the same profile is required")
		}
		if parserMissing(settings, profile.Format) {
			reader.fail(prefix+"FORMAT", "needs the fields or the expression of that parser")
		}
		for _, previous := range settings.Profiles {
			if previous.Namespace == profile.Namespace && previous.Workload == profile.Workload && previous.Container == profile.Container {
				reader.fail(prefix+"NAMESPACE", "selects the same containers as an earlier profile")
			}
		}
		settings.Profiles = append(settings.Profiles, profile)
	}
}

func parserMissing(settings *LogsProcessing, format string) bool {
	switch format {
	case "json":
		return len(settings.JSON.Fields) == 0
	case "logfmt":
		return len(settings.Logfmt.Fields) == 0
	case "regex":
		return settings.Regex.Expression == nil
	}
	return false
}
