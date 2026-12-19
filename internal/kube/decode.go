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
)

// listPage is the metadata of one page of a list.
type listPage struct {
	Continue        string `json:"continue"`
	ResourceVersion string `json:"resourceVersion"`
}

// decodeList streams a list object, holding one item at a time, and returns its metadata. An item
// whose fields have the wrong types is counted in skipped; broken JSON, a second items array, an
// oversized token or data after the object is an error.
func decodeList[T any](body io.Reader, keep func(*T), skipped *int) (listPage, error) {
	decoder := json.NewDecoder(body)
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
			if err := decodeItems(decoder, keep, skipped); err != nil {
				return listPage{}, err
			}
		default:
			var ignored json.RawMessage
			if err := decoder.Decode(&ignored); err != nil {
				return listPage{}, err
			}
		}
	}
	// The closing brace: a cut response is an error, not a shorter list.
	if _, err = decoder.Token(); err != nil {
		return listPage{}, err
	}
	if _, err = decoder.Token(); err != io.EOF {
		return listPage{}, errNotAList
	}
	return page, nil
}

func decodeItems[T any](decoder *json.Decoder, keep func(*T), skipped *int) error {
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
		var item T
		err := decoder.Decode(&item)
		if _, wrongType := errors.AsType[*json.UnmarshalTypeError](err); wrongType {
			*skipped++
			continue
		}
		if err != nil {
			return err
		}
		keep(&item)
	}
	_, err = decoder.Token()
	return err
}
