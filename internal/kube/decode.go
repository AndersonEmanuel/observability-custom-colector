package kube

import (
	"encoding/json"
	"errors"
	"io"
)

var errNotAList = errors.New("not a Kubernetes list")

const (
	maxContinueToken   = 4096
	maxResourceVersion = 1024
	// maxItemBytes bounds one object of a list or a watch before it is decoded into Go values. The
	// API server stores at most about 1.5 MiB per object, and the fields of a valid object that
	// the collector reads are far smaller. A larger object is skipped and counted.
	maxItemBytes = 1 << 20
	// itemWindow is how far the list decoder may read past the start of the current object. An
	// object that does not end within it breaks the page, like a cut response: the decoder never
	// buffers more than this window, whatever the page holds.
	itemWindow = 2 * maxItemBytes
	// maxItemEntries bounds the array elements and object fields of one object. Typed decoding can
	// turn a three-byte "{}," into a struct of hundreds of bytes; with this bound one object can
	// never take more than a few MiB, even when every entry is such an element.
	maxItemEntries = 32 << 10
)

// listPage is the metadata of one page of a list.
type listPage struct {
	Continue        string `json:"continue"`
	ResourceVersion string `json:"resourceVersion"`
}

// decodeList streams a list object, holding one item at a time, and returns its metadata. An item
// whose fields have the wrong types or that is past the item bounds is counted in skipped; broken
// JSON, a missing or second items array, an oversized token, an object longer than the item
// window or data after the object is an error.
func decodeList[T any](body io.Reader, keep func(*T), skipped *int) (listPage, error) {
	window := &readWindow{reader: body, limit: itemWindow}
	decoder := json.NewDecoder(window)
	token, err := decoder.Token()
	if err != nil {
		return listPage{}, err
	}
	if token != json.Delim('{') {
		return listPage{}, errNotAList
	}
	var page listPage
	itemsSeen := false
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return listPage{}, err
		}
		switch key {
		case "metadata":
			if err := decoder.Decode(&page); err != nil {
				return listPage{}, err
			}
			if len(page.Continue) > maxContinueToken || len(page.ResourceVersion) > maxResourceVersion {
				return listPage{}, errNotAList
			}
		case "items":
			if itemsSeen {
				return listPage{}, errNotAList
			}
			itemsSeen = true
			if err := decodeItems(decoder, window, keep, skipped); err != nil {
				return listPage{}, err
			}
		default:
			var ignored json.RawMessage
			if err := decoder.Decode(&ignored); err != nil {
				return listPage{}, err
			}
		}
	}
	if !itemsSeen { // a list without items, even an empty or null one, is not a list
		return listPage{}, errNotAList
	}
	// The closing brace: a cut response is an error, not a shorter list.
	if _, err = decoder.Token(); err != nil {
		return listPage{}, err
	}
	if _, err = decoder.Token(); err != io.EOF || window.exhausted() {
		return listPage{}, errNotAList
	}
	return page, nil
}

func decodeItems[T any](decoder *json.Decoder, window *readWindow, keep func(*T), skipped *int) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token == nil { // "items": null is an empty list
		return nil
	}
	if token != json.Delim('[') {
		return errNotAList
	}
	for decoder.More() {
		window.advance(decoder.InputOffset())
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return err // the framing is broken: nothing after it can be trusted
		}
		var item T
		if target, ok := any(&item).(*json.RawMessage); ok {
			*target = raw // the reader checks the bounds itself, the same way for lists and watches
		} else if !withinItemBounds(raw) || json.Unmarshal(raw, &item) != nil {
			// The JSON is well formed, so a wrong type or a malformed time costs this item only.
			*skipped++
			continue
		}
		keep(&item)
	}
	_, err = decoder.Token()
	return err
}

// withinItemBounds tells whether one well-formed JSON object is within maxItemBytes and
// maxItemEntries. Every array element and object field past the first is preceded by a comma, and
// every array or object starts with a bracket, so counting them outside strings bounds the
// entries.
func withinItemBounds(raw []byte) bool {
	if len(raw) > maxItemBytes {
		return false
	}
	quoted, entries := false, 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '"':
			quoted = !quoted
		case '\\':
			if quoted {
				i++ // the escaped character, which may be a quote
			}
		case ',', '{', '[':
			if !quoted {
				entries++
				if entries > maxItemEntries {
					return false
				}
			}
		}
	}
	return true
}

// readWindow lets the list decoder read at most limit bytes past the position it last advanced to.
// The decoder buffers whole values, so this bounds its buffer by the window, not by the page.
type readWindow struct {
	reader io.Reader
	limit  int64 // the input offset reading may not pass
	read   int64
}

func (window *readWindow) Read(buffer []byte) (int, error) {
	remaining := window.limit - window.read
	if remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(buffer)) > remaining {
		buffer = buffer[:remaining]
	}
	count, err := window.reader.Read(buffer)
	window.read += int64(count)
	return count, err
}

// advance moves the window to start at offset, the input offset of the next value.
func (window *readWindow) advance(offset int64) { window.limit = offset + itemWindow }

// exhausted tells whether reading stopped at the window rather than at the end of the body.
func (window *readWindow) exhausted() bool { return window.read >= window.limit }
