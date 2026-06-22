package scheduler

import (
	"crypto/tls"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"sync/atomic"
	"time"

	"crawler-scheduler/internal/models"
)

type Downloader struct {
	client    *http.Client
	proxyPool []string
	proxyIdx  uint64
}

type DownloadResult struct {
	StatusCode   int
	Body         string
	ResponseTime int64
	Error        error
	ErrorType    string
}

func NewDownloader(timeoutMs int, proxyPool []string) *Downloader {
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		MaxIdleConns:    100,
		IdleConnTimeout: 90 * time.Second,
	}

	return &Downloader{
		client: &http.Client{
			Timeout:   time.Duration(timeoutMs) * time.Millisecond,
			Transport: transport,
		},
		proxyPool: proxyPool,
	}
}

func (d *Downloader) Get(targetURL string, headers map[string]string) *DownloadResult {
	result := &DownloadResult{}

	req, err := http.NewRequest("GET", targetURL, nil)
	if err != nil {
		result.Error = err
		result.ErrorType = "request_build"
		return result
	}

	for k, v := range headers {
		req.Header.Set(k, v)
	}

	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", getRandomUserAgent())
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8")
	}
	if req.Header.Get("Accept-Language") == "" {
		req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
	}

	proxy := d.getNextProxy()
	if proxy != "" {
		proxyURL, err := url.Parse(proxy)
		if err == nil {
			d.client.Transport.(*http.Transport).Proxy = http.ProxyURL(proxyURL)
		}
	} else {
		d.client.Transport.(*http.Transport).Proxy = nil
	}

	startTime := time.Now()
	resp, err := d.client.Do(req)
	result.ResponseTime = time.Since(startTime).Milliseconds()

	if err != nil {
		result.Error = err
		if urlErr, ok := err.(*url.Error); ok {
			if urlErr.Timeout() {
				result.ErrorType = "timeout"
			} else {
				result.ErrorType = "network"
			}
		} else {
			result.ErrorType = "network"
		}
		return result
	}
	defer resp.Body.Close()

	result.StatusCode = resp.StatusCode

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		result.Error = err
		result.ErrorType = "read_body"
		return result
	}

	result.Body = string(body)

	if resp.StatusCode >= 400 {
		result.Error = fmt.Errorf("HTTP %d: %s", resp.StatusCode, http.StatusText(resp.StatusCode))
		if resp.StatusCode >= 500 {
			result.ErrorType = "server_error"
		} else if resp.StatusCode == 404 {
			result.ErrorType = "not_found"
		} else if resp.StatusCode == 403 {
			result.ErrorType = "forbidden"
		} else {
			result.ErrorType = "client_error"
		}
	}

	return result
}

func (d *Downloader) getNextProxy() string {
	if len(d.proxyPool) == 0 {
		return ""
	}
	idx := atomic.AddUint64(&d.proxyIdx, 1) % uint64(len(d.proxyPool))
	return d.proxyPool[idx]
}

func getRandomUserAgent() string {
	userAgents := []string{
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0",
		"Mozilla/5.0 (Macintosh; Intel Mac OS X 14_1) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.1 Safari/605.1.15",
		"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
		"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0",
	}
	return userAgents[rand.Intn(len(userAgents))]
}

func (r *DownloadResult) IsSuccess() bool {
	return r.Error == nil && r.StatusCode >= 200 && r.StatusCode < 400
}

func (r *DownloadResult) ShouldRetry(maxRetry int, currentRetry int) bool {
	if currentRetry >= maxRetry {
		return false
	}

	if r.ErrorType == "timeout" || r.ErrorType == "network" || r.ErrorType == "server_error" {
		return true
	}

	return false
}

func (r *DownloadResult) ToErrorLog(taskID uint64, url string, retryCount int) *models.ErrorLog {
	errMsg := ""
	if r.Error != nil {
		errMsg = r.Error.Error()
	}
	return models.NewErrorLog(taskID, url, r.ErrorType, errMsg, r.StatusCode)
}
