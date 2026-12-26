package qqbotapi

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Media file type codes per QQ Bot API v2.
const (
	MediaImage = 1
	MediaVideo = 2
	MediaVoice = 3
	MediaFile  = 4

	// SmallUploadThreshold is the cutoff above which chunked upload is used (5 MB).
	SmallUploadThreshold int64 = 5 << 20
	// MaxUploadSize caps total upload size (100 MB).
	MaxUploadSize int64 = 100 << 20
	// md5PrefixSize is the prefix length used by QQ's upload_prepare md5_10m field.
	md5PrefixSize int64 = 10_002_432
	// maxChunkConcurrency limits parallel COS PUT requests.
	maxChunkConcurrency = 4
)

// UploadResponse is returned by /files upload and chunked complete_upload.
type UploadResponse struct {
	FileUUID string `json:"file_uuid"`
	FileInfo string `json:"file_info"`
	TTL      int64  `json:"ttl"`
}

// DetectMediaType maps a local file extension to QQ's file_type code.
// Native QQ voice formats (.mp3, .wav, .silk, .slk) upload directly without transcoding.
func DetectMediaType(path string) int {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp":
		return MediaImage
	case ".mp4", ".mov":
		return MediaVideo
	case ".mp3", ".wav", ".silk", ".slk":
		return MediaVoice
	default:
		return MediaFile
	}
}

// UploadFile uploads a local file using Base64 file_data for files <= 5MB or
// 4-step chunked upload (upload_prepare → PUT → upload_part_finish → complete)
// for larger files up to 100MB.
func (c *Client) UploadFile(ctx context.Context, t Target, fileType int, localPath string) (*UploadResponse, error) {
	st, err := os.Stat(localPath)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("qqbotapi: %s is not a regular file", localPath)
	}
	if st.Size() == 0 {
		return nil, fmt.Errorf("qqbotapi: %s is empty", localPath)
	}
	if st.Size() > MaxUploadSize {
		return nil, fmt.Errorf("qqbotapi: file size %d exceeds 100MB limit", st.Size())
	}
	if st.Size() <= SmallUploadThreshold {
		return c.UploadSmall(ctx, t, fileType, localPath)
	}
	return c.UploadChunked(ctx, t, fileType, localPath)
}

// UploadSmall uploads a file <= 5MB directly via Base64 `file_data`.
func (c *Client) UploadSmall(ctx context.Context, t Target, fileType int, localPath string) (*UploadResponse, error) {
	path, err := mediaUploadPathE(t)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(localPath)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() == 0 || st.Size() > SmallUploadThreshold {
		return nil, fmt.Errorf("qqbotapi: invalid small upload file %s (size=%d)", localPath, st.Size())
	}
	data, err := os.ReadFile(localPath)
	if err != nil {
		return nil, err
	}
	body := map[string]any{
		"file_type":    fileType,
		"file_data":    base64.StdEncoding.EncodeToString(data),
		"srv_send_msg": false,
	}
	if fileType == MediaFile {
		body["file_name"] = filepath.Base(localPath)
	}
	var out UploadResponse
	if err := c.Call(ctx, http.MethodPost, path, body, &out); err != nil {
		return nil, err
	}
	if out.FileInfo == "" {
		return nil, errors.New("qqbotapi: empty file_info in upload response")
	}
	return &out, nil
}

type uploadPart struct {
	Index        int    `json:"index"`
	PresignedURL string `json:"presigned_url"`
}

type uploadPrepareResp struct {
	UploadID    string       `json:"upload_id"`
	BlockSize   int64        `json:"block_size"`
	Parts       []uploadPart `json:"parts"`
	Concurrency int          `json:"concurrency"`
}

// UploadChunked uploads a large local file via QQ's 4-step chunked protocol.
func (c *Client) UploadChunked(ctx context.Context, t Target, fileType int, localPath string) (*UploadResponse, error) {
	prepPath, err := uploadPreparePathE(t)
	if err != nil {
		return nil, err
	}
	completePath, err := mediaUploadPathE(t)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(localPath)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() == 0 || st.Size() > MaxUploadSize {
		return nil, fmt.Errorf("qqbotapi: invalid chunked upload file %s (size=%d)", localPath, st.Size())
	}
	fileSize := st.Size()
	fileMD5, fileSHA1, md510m, err := computeFileHashes(localPath, fileSize)
	if err != nil {
		return nil, err
	}

	var prep uploadPrepareResp
	if err := c.Call(ctx, http.MethodPost, prepPath, map[string]any{
		"file_type": fileType,
		"file_name": filepath.Base(localPath),
		"file_size": fileSize,
		"md5":       fileMD5,
		"sha1":      fileSHA1,
		"md5_10m":   md510m,
	}, &prep); err != nil {
		return nil, err
	}
	if prep.UploadID == "" || prep.BlockSize <= 0 || len(prep.Parts) == 0 {
		return nil, errors.New("qqbotapi: incomplete upload_prepare response")
	}

	conc := prep.Concurrency
	if conc <= 0 {
		conc = 1
	}
	if conc > maxChunkConcurrency {
		conc = maxChunkConcurrency
	}

	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	var errOnce sync.Once
	var firstErr error
	recordErr := func(e error) {
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	for _, part := range prep.Parts {
		part := part
		if pctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := c.uploadOnePart(pctx, t, prep.UploadID, prep.BlockSize, fileSize, localPath, part); err != nil {
				recordErr(err)
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := pctx.Err(); err != nil {
		return nil, err
	}

	var out UploadResponse
	if err := c.Call(ctx, http.MethodPost, completePath, map[string]any{
		"upload_id": prep.UploadID,
	}, &out); err != nil {
		return nil, err
	}
	if out.FileInfo == "" {
		return nil, errors.New("qqbotapi: empty file_info in complete_upload response")
	}
	return &out, nil
}

func (c *Client) uploadOnePart(ctx context.Context, t Target, uploadID string, blockSize, fileSize int64, localPath string, part uploadPart) error {
	finPath, err := uploadPartFinishPathE(t)
	if err != nil {
		return err
	}
	offset := int64(part.Index-1) * blockSize
	length := blockSize
	if offset+length > fileSize {
		length = fileSize - offset
	}
	if offset < 0 || length <= 0 {
		return fmt.Errorf("qqbotapi: invalid part range index=%d offset=%d", part.Index, offset)
	}
	buf, err := readFileSlice(localPath, offset, length)
	if err != nil {
		return err
	}
	if int64(len(buf)) != length {
		return fmt.Errorf("qqbotapi: short read for part %d: got %d want %d", part.Index, len(buf), length)
	}
	sum := md5.Sum(buf)
	partMD5 := hex.EncodeToString(sum[:])

	var putErr error
	for attempt := 0; attempt < 3; attempt++ {
		putErr = c.putPresigned(ctx, part.PresignedURL, buf)
		if putErr == nil {
			break
		}
		var apiErr *APIError
		if errors.As(putErr, &apiErr) && apiErr.Status >= 400 && apiErr.Status < 500 && apiErr.Status != http.StatusTooManyRequests {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt < 2 {
			sleepCtx(ctx, time.Second<<attempt)
		}
	}
	if putErr != nil {
		return fmt.Errorf("qqbotapi: PUT part %d: %w", part.Index, putErr)
	}

	var finErr error
	for attempt := 0; attempt < 3; attempt++ {
		finErr = c.Call(ctx, http.MethodPost, finPath, map[string]any{
			"upload_id":  uploadID,
			"part_index": part.Index,
			"block_size": length,
			"md5":        partMD5,
		}, nil)
		if finErr == nil {
			break
		}
		var apiErr *APIError
		if errors.As(finErr, &apiErr) && apiErr.Status >= 400 && apiErr.Status < 500 && !apiErr.IsRateLimit() {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt < 2 {
			sleepCtx(ctx, time.Second<<attempt)
		}
	}
	if finErr != nil {
		return fmt.Errorf("qqbotapi: finish part %d: %w", part.Index, finErr)
	}
	return nil
}

func (c *Client) putPresigned(ctx context.Context, rawURL string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, rawURL, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(data))
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 != 2 {
		return &APIError{Status: resp.StatusCode, Path: "presigned_put"}
	}
	return nil
}

// SendLocalFile uploads a local file (auto-detecting media type and small/chunked)
// and sends it to the target as a rich media message.
func (c *Client) SendLocalFile(ctx context.Context, t Target, localPath, caption string, opts SendOptions) (*MessageResponse, error) {
	ft := DetectMediaType(localPath)
	up, err := c.UploadFile(ctx, t, ft, localPath)
	if err != nil {
		return nil, err
	}
	return c.SendMediaMessage(ctx, t, up.FileInfo, caption, opts)
}

// DownloadAttachment downloads an inbound attachment URL into dir/name (max 100MB).
func (c *Client) DownloadAttachment(ctx context.Context, rawURL, dir, name string) (string, error) {
	if rawURL == "" {
		return "", errors.New("qqbotapi: empty attachment url")
	}
	// QQ sometimes returns protocol-relative URLs.
	if strings.HasPrefix(rawURL, "//") {
		rawURL = "https:" + rawURL
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return "", errors.New("qqbotapi: invalid attachment url scheme or host")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", c.userAgent())
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return "", &APIError{Status: resp.StatusCode, Path: parsed.Host + parsed.Path}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	name = filepath.Base(strings.TrimSpace(name))
	if name == "" || name == "." || name == ".." || name == string(filepath.Separator) {
		name = "attachment"
	}
	p := filepath.Join(dir, name)
	f, err := os.Create(p)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(f, io.LimitReader(resp.Body, MaxUploadSize+1))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(p)
		return "", err
	}
	if n > MaxUploadSize {
		_ = os.Remove(p)
		return "", fmt.Errorf("qqbotapi: attachment exceeds %d bytes", MaxUploadSize)
	}
	return p, nil
}

func computeFileHashes(path string, fileSize int64) (md5Hex, sha1Hex, md510mHex string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", "", err
	}
	defer f.Close()

	hMD5 := md5.New()
	hSHA1 := sha1.New()
	h10M := md5.New()
	need10M := fileSize > md5PrefixSize
	var consumed int64
	buf := make([]byte, 32*1024)
	for {
		n, rerr := f.Read(buf)
		if n > 0 {
			b := buf[:n]
			_, _ = hMD5.Write(b)
			_, _ = hSHA1.Write(b)
			if need10M {
				rem := md5PrefixSize - consumed
				if rem > 0 {
					if int64(n) > rem {
						_, _ = h10M.Write(b[:rem])
					} else {
						_, _ = h10M.Write(b)
					}
				}
			}
			consumed += int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return "", "", "", rerr
		}
	}
	md5Hex = hex.EncodeToString(hMD5.Sum(nil))
	sha1Hex = hex.EncodeToString(hSHA1.Sum(nil))
	if need10M {
		md510mHex = hex.EncodeToString(h10M.Sum(nil))
	} else {
		md510mHex = md5Hex
	}
	return md5Hex, sha1Hex, md510mHex, nil
}

func readFileSlice(path string, offset, length int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, length)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:n], nil
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
