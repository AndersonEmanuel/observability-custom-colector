package kube

import (
	"encoding/json"
	"errors"
	"io"
)

var errNotAList = errors.New("not a Kubernetes list")

// decodeList streams a list object, holding one item at a time, and returns its continue token.
// An item whose fields have the wrong types is counted in skipped; broken JSON is an error.
func decodeList[T any](body io.Reader, keep func(*T), skipped *int) (string, error) {
	decoder := json.NewDecoder(body)
	token, err := decoder.Token()
	if err != nil {
		return "", err
	}
	if token != json.Delim('{') {
		return "", errNotAList
	}
	next := ""
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return "", err
		}
		switch key {
		case "metadata":
			var metadata struct {
				Continue string `json:"continue"`
			}
			if err := decoder.Decode(&metadata); err != nil {
				return "", err
			}
			next = metadata.Continue
		case "items":
			if err := decodeItems(decoder, keep, skipped); err != nil {
				return "", err
			}
		default:
			var ignored json.RawMessage
			if err := decoder.Decode(&ignored); err != nil {
				return "", err
			}
		}
	}
	_, err = decoder.Token() // the closing brace: a cut response is an error, not a shorter list
	return next, err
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
