package kube

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/netguard"
)

const (
	maxUsageBytes = 1 << 20
	usagePrefix   = "kubelet_volume_stats_"
)

// VolumeUsage is how full a claim is, in percent. A negative value is not known.
type VolumeUsage struct{ Space, Inodes float64 }

// usageReader asks a Prometheus API that answers for one namespace at a time, such as port 9092 of
// the Thanos Querier of OpenShift.
type usageReader struct {
	url, tokenPath string
	http           *http.Client
}

// ReadVolumeUsage makes ReadResources also ask baseURL how full the claims are.
func (client *Client) ReadVolumeUsage(baseURL, caPath string) error {
	roots, err := LoadCA(caPath)
	if err != nil {
		return fmt.Errorf("COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE: %w", err)
	}
	client.volumeUsage = &usageReader{url: baseURL + "/api/v1/query", tokenPath: client.tokenPath, http: &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{ // no Proxy: the request carries the service account token
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots},
			DialContext:     netguard.Dialer(false).DialContext,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	return nil
}

// read adds the usage of the claims in state. A namespace that fails is only named in Failures.
func (usageReader *usageReader) read(cycleContext context.Context, state *Resources) {
	const kind = "volume_usage"
	claims := map[string]map[string]bool{}
	for _, claim := range state.Claims {
		if claims[claim.Namespace] == nil {
			claims[claim.Namespace] = map[string]bool{}
		}
		claims[claim.Namespace][claim.Name] = true
	}
	for _, namespace := range slices.Sorted(maps.Keys(claims)) {
		if cycleContext.Err() != nil {
			return
		}
		stats, reason := usageReader.query(cycleContext, namespace)
		if reason != "" {
			state.Failures = append(state.Failures, ReadFailure{kind, namespace, reason})
			continue
		}
		for name := range claims[namespace] { // what else the answer names is ignored
			usage := VolumeUsage{
				Space:  percent(stats[name], "used_bytes", "capacity_bytes"),
				Inodes: percent(stats[name], "inodes_used", "inodes"),
			}
			if usage.Space >= 0 || usage.Inodes >= 0 {
				state.VolumeUsage[ObjectKey{namespace, name}] = usage
			}
		}
	}
}

// query returns the numbers of each claim by the end of the metric's name, or why there are none.
func (usageReader *usageReader) query(requestContext context.Context, namespace string) (stats map[string]map[string]float64, reason string) {
	token, err := config.ReadSecret(usageReader.tokenPath) // it rotates
	if err != nil {
		return nil, "token_unreadable"
	}
	// The namespace is a valid Kubernetes name: it has no quote to escape.
	query := url.Values{"namespace": {namespace}, "query": {
		`{__name__=~"` + usagePrefix + `(used_bytes|capacity_bytes|inodes_used|inodes)",namespace="` + namespace + `"}`,
	}}
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, usageReader.url+"?"+query.Encode(), nil)
	if err != nil {
		return nil, "invalid_request"
	}
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := usageReader.http.Do(request)
	if err != nil {
		return nil, failureReason(err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return nil, "http_" + strconv.Itoa(response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxUsageBytes+1))
	if err != nil {
		return nil, failureReason(err)
	}
	if len(body) > maxUsageBytes {
		return nil, "answer_too_large"
	}
	return parseUsage(body)
}

func parseUsage(body []byte) (stats map[string]map[string]float64, reason string) {
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			Type   string `json:"resultType"`
			Result []struct {
				Metric struct {
					Name  string `json:"__name__"`
					Claim string `json:"persistentvolumeclaim"`
				} `json:"metric"`
				Value [2]any `json:"value"` // a time and a number as text
			} `json:"result"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.Status != "success" || answer.Data.Type != "vector" {
		return nil, "invalid_answer"
	}
	stats = map[string]map[string]float64{}
	for _, sample := range answer.Data.Result {
		text, _ := sample.Value[1].(string)
		value, err := strconv.ParseFloat(text, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || len(sample.Metric.Name) <= len(usagePrefix) {
			continue
		}
		if stats[sample.Metric.Claim] == nil {
			stats[sample.Metric.Claim] = map[string]float64{}
		}
		stats[sample.Metric.Claim][sample.Metric.Name[len(usagePrefix):]] = value
	}
	return stats, ""
}

// percent is -1 unless both numbers are there and the total is above zero.
func percent(stats map[string]float64, used, total string) float64 {
	part, known := stats[used]
	if whole := stats[total]; known && whole > 0 {
		return min(part/whole*100, 100)
	}
	return -1
}
