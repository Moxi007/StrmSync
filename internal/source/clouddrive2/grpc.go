package clouddrive2

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/http2"
)

const (
	grpcCodeOK                = 0
	grpcCodeCanceled          = 1
	grpcCodeDeadlineExceeded  = 4
	grpcCodeNotFound          = 5
	grpcCodePermissionDenied  = 7
	grpcCodeResourceExhausted = 8
	grpcCodeUnavailable       = 14
	grpcCodeUnauthenticated   = 16

	// 单帧 protobuf 上限 32 MiB，防恶意超大帧或 gzip 炸弹 OOM。
	maxGRPCFrameBytes = 32 << 20
)

// 单次 server-streaming RPC 的累计帧数与累计解码字节硬上限（变量形式便于单测边界验证）。
var (
	maxGRPCStreamFrames     = 4096
	maxGRPCStreamTotalBytes = int64(128 << 20)
)

type grpcStatusError struct {
	Code    int
	Message string
}

func (e *grpcStatusError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("gRPC error (code=%d): %s", e.Code, e.Message)
	}
	return fmt.Sprintf("gRPC error (code=%d)", e.Code)
}

func (e *grpcStatusError) isRetryable() bool {
	switch e.Code {
	case grpcCodeDeadlineExceeded, grpcCodeResourceExhausted, grpcCodeUnavailable:
		return true
	default:
		return false
	}
}

func isUnauthenticatedErr(err error) bool {
	var ge *grpcStatusError
	return errors.As(err, &ge) && ge.Code == grpcCodeUnauthenticated
}

func isRetryableGRPCError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var ge *grpcStatusError
	if errors.As(err, &ge) {
		return ge.isRetryable()
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	return errors.Is(err, io.ErrUnexpectedEOF)
}

type grpcClient struct {
	h2cClient  *http.Client
	h2TLS      *http.Client
	httpClient *http.Client
	timeout    time.Duration
}

func newGRPCClient(timeout time.Duration, safeHTTP *http.Client) *grpcClient {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	dialer := &net.Dialer{
		Timeout:   min(timeout, 15*time.Second),
		KeepAlive: 30 * time.Second,
	}
	// http:// -> h2c 明文 HTTP/2（CloudDrive2 默认 19798 端口即为 h2c gRPC）
	h2cTr := &http2.Transport{
		AllowHTTP: true,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},
		ReadIdleTimeout: 30 * time.Second,
		PingTimeout:     10 * time.Second,
	}
	// https:// -> 标准 TLS ALPN HTTP/2
	h2TLSTr := &http2.Transport{
		DialTLSContext: func(ctx context.Context, network, addr string, cfg *tls.Config) (net.Conn, error) {
			var tlsCfg *tls.Config
			if cfg != nil {
				tlsCfg = cfg.Clone()
			} else {
				tlsCfg = &tls.Config{}
			}
			if len(tlsCfg.NextProtos) == 0 {
				tlsCfg.NextProtos = []string{http2.NextProtoTLS}
			}
			tlsDialer := &tls.Dialer{NetDialer: dialer, Config: tlsCfg}
			return tlsDialer.DialContext(ctx, network, addr)
		},
		ReadIdleTimeout: 30 * time.Second,
		PingTimeout:     10 * time.Second,
	}
	return &grpcClient{
		h2cClient:  &http.Client{Transport: h2cTr},
		h2TLS:      &http.Client{Transport: h2TLSTr},
		httpClient: safeHTTP,
		timeout:    timeout,
	}
}

func (c *grpcClient) transportFor(endpoint string) *http.Client {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(endpoint)), "https://") {
		return c.h2TLS
	}
	return c.h2cClient
}

func encodeGRPCFrame(payload []byte) []byte {
	frame := make([]byte, 5+len(payload))
	frame[0] = 0 // uncompressed
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	return frame
}

func readGRPCFrame(r io.Reader, grpcEncoding string) ([]byte, error) {
	var hdr [5]byte
	_, err := io.ReadFull(r, hdr[:])
	if err != nil {
		return nil, err
	}
	compressed := hdr[0]
	length := binary.BigEndian.Uint32(hdr[1:5])
	if length > maxGRPCFrameBytes {
		return nil, fmt.Errorf("gRPC 帧体积超限 (%d > %d)", length, maxGRPCFrameBytes)
	}
	buf := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
	}
	if compressed == 0 {
		return buf, nil
	}
	if compressed == 1 && strings.EqualFold(strings.TrimSpace(grpcEncoding), "gzip") {
		gz, err := gzip.NewReader(bytes.NewReader(buf))
		if err != nil {
			return nil, fmt.Errorf("解压 gRPC gzip 帧失败: %w", err)
		}
		defer gz.Close()
		out, err := io.ReadAll(io.LimitReader(gz, maxGRPCFrameBytes+1))
		if err != nil {
			return nil, fmt.Errorf("读取 gRPC gzip 帧失败: %w", err)
		}
		if len(out) > maxGRPCFrameBytes {
			return nil, fmt.Errorf("解压后 gRPC 帧体积超限 (> %d)", maxGRPCFrameBytes)
		}
		return out, nil
	}
	return nil, fmt.Errorf("不支持的 gRPC 压缩编码: flag=%d encoding=%q", compressed, grpcEncoding)
}

func checkGRPCTrailers(resp *http.Response) error {
	rawStatus := resp.Trailer.Get("Grpc-Status")
	rawMsg := resp.Trailer.Get("Grpc-Message")
	if rawStatus == "" {
		rawStatus = resp.Header.Get("Grpc-Status")
		if rawMsg == "" {
			rawMsg = resp.Header.Get("Grpc-Message")
		}
	}
	if rawStatus == "" {
		if resp.StatusCode == http.StatusUnauthorized {
			return &grpcStatusError{Code: grpcCodeUnauthenticated, Message: "HTTP 401 Unauthorized"}
		}
		if resp.StatusCode == http.StatusForbidden {
			return &grpcStatusError{Code: grpcCodePermissionDenied, Message: "HTTP 403 Forbidden"}
		}
		if resp.StatusCode != http.StatusOK {
			return &grpcStatusError{Code: grpcCodeUnavailable, Message: fmt.Sprintf("HTTP %d", resp.StatusCode)}
		}
		return nil
	}
	code, err := strconv.Atoi(strings.TrimSpace(rawStatus))
	if err != nil {
		return fmt.Errorf("无效 Grpc-Status: %q", rawStatus)
	}
	if code == grpcCodeOK {
		return nil
	}
	msg, uErr := url.PathUnescape(rawMsg)
	if uErr != nil {
		msg = rawMsg
	}
	return &grpcStatusError{Code: code, Message: msg}
}

func (c *grpcClient) buildRequest(ctx context.Context, endpoint, fullMethod, bearerToken string, reqPayload []byte) (*http.Request, error) {
	u := strings.TrimRight(endpoint, "/") + fullMethod
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(encodeGRPCFrame(reqPayload)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	req.Header.Set("Grpc-Accept-Encoding", "identity, gzip")
	req.Header.Set("User-Agent", "StrmSync-CD2/1.0")
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	return req, nil
}

func (c *grpcClient) unary(ctx context.Context, endpoint, fullMethod, bearerToken string, reqPayload []byte) ([]byte, error) {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := c.buildRequest(callCtx, endpoint, fullMethod, bearerToken, reqPayload)
	if err != nil {
		return nil, err
	}
	resp, err := c.transportFor(endpoint).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	// 先读首帧（Trailers-Only 错误时直接 EOF）
	enc := resp.Header.Get("Grpc-Encoding")
	payload, fErr := readGRPCFrame(resp.Body, enc)
	if fErr != nil && !errors.Is(fErr, io.EOF) {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxGRPCFrameBytes))
		if trErr := checkGRPCTrailers(resp); trErr != nil {
			return nil, trErr
		}
		return nil, fErr
	}
	// unary RPC 必须读至 EOF 以完整触发 HTTP/2 trailers 填充，同时拒绝多余帧或尾随数据
	extra, dErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxGRPCFrameBytes+1))
	if extra > maxGRPCFrameBytes {
		cancel()
		return nil, fmt.Errorf("gRPC unary 响应尾随数据超过安全上限 (%d 字节)", maxGRPCFrameBytes)
	}
	if trErr := checkGRPCTrailers(resp); trErr != nil {
		return nil, trErr
	}
	if dErr != nil {
		return nil, dErr
	}
	if extra > 0 {
		return nil, errors.New("gRPC unary 响应包含多余帧或尾随数据")
	}
	if errors.Is(fErr, io.EOF) {
		return nil, nil
	}
	return payload, nil
}

func (c *grpcClient) serverStream(
	ctx context.Context,
	endpoint, fullMethod, bearerToken string,
	reqPayload []byte,
	onFrame func([]byte) error,
) error {
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := c.buildRequest(callCtx, endpoint, fullMethod, bearerToken, reqPayload)
	if err != nil {
		return err
	}
	resp, err := c.transportFor(endpoint).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	enc := resp.Header.Get("Grpc-Encoding")
	var (
		frameCount int
		totalBytes int64
	)
	for {
		payload, fErr := readGRPCFrame(resp.Body, enc)
		if errors.Is(fErr, io.EOF) {
			break
		}
		if fErr != nil {
			if trErr := checkGRPCTrailers(resp); trErr != nil {
				return trErr
			}
			return fErr
		}
		frameCount++
		if maxGRPCStreamFrames > 0 && frameCount > maxGRPCStreamFrames {
			cancel()
			return fmt.Errorf("gRPC 流帧数超过安全上限 (%d)", maxGRPCStreamFrames)
		}
		totalBytes += int64(len(payload))
		if maxGRPCStreamTotalBytes > 0 && totalBytes > maxGRPCStreamTotalBytes {
			cancel()
			return fmt.Errorf("gRPC 流累计解码体积超过安全上限 (%d 字节)", maxGRPCStreamTotalBytes)
		}
		if err := onFrame(payload); err != nil {
			cancel()
			return err
		}
	}
	return checkGRPCTrailers(resp)
}
