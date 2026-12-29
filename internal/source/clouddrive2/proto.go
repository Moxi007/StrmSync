package clouddrive2

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// 本文件实现基于官方 clouddrive.proto (v1.2.0) 精确字段号的零依赖 Proto3 编解码，
// 避免引入重型 google.golang.org/grpc 与 protobuf 运行时导致静态二进制体积膨胀。

const (
	wireVarint = 0
	wire64Bit  = 1
	wireBytes  = 2
	wire32Bit  = 5

	maxProtoDepth = 32
)

// SystemInfo 对应 clouddrive.CloudDriveSystemInfo。
type SystemInfo struct {
	IsLogin       bool   `json:"is_login"`
	UserName      string `json:"user_name"`
	SystemReady   bool   `json:"system_ready"`
	SystemMessage string `json:"system_message,omitempty"`
	HasError      bool   `json:"has_error"`
}

// jwtTokenReply 对应 clouddrive.JWTToken。
type jwtTokenReply struct {
	Success      bool
	ErrorMessage string
	Token        string
	ExpSeconds   int64
}

// downloadURLPathInfo 对应 clouddrive.DownloadUrlPathInfo。
type downloadURLPathInfo struct {
	DownloadURLPath   string
	ExpiresIn         uint64
	DirectURL         string
	UserAgent         string
	AdditionalHeaders map[string]string
}

// cdFile 对应 clouddrive.CloudDriveFile 的扫描所需字段。
type cdFile struct {
	ID              string
	Name            string
	FullPathName    string
	Size            int64
	FileType        int32 // 0=Directory, 1=File, 2=Other
	CreateTimeSec   int64
	WriteTimeSec    int64
	IsDirectory     bool
	IsForbidden     bool
	DownloadURLPath *downloadURLPathInfo
}

func (f *cdFile) isDir() bool {
	return f.IsDirectory || f.FileType == 0
}

func (f *cdFile) modTimeSec() int64 {
	if f.WriteTimeSec > 0 {
		return f.WriteTimeSec
	}
	return f.CreateTimeSec
}

// --- Proto3 编码原语 ---

func appendTag(dst []byte, fieldNum uint32, wireType uint32) []byte {
	return binary.AppendUvarint(dst, uint64(fieldNum)<<3|uint64(wireType))
}

func appendStringField(dst []byte, fieldNum uint32, val string) []byte {
	if val == "" {
		return dst
	}
	dst = appendTag(dst, fieldNum, wireBytes)
	dst = binary.AppendUvarint(dst, uint64(len(val)))
	return append(dst, val...)
}

func appendBoolField(dst []byte, fieldNum uint32, val bool) []byte {
	if !val {
		return dst
	}
	dst = appendTag(dst, fieldNum, wireVarint)
	return append(dst, 1)
}

func appendVarintField(dst []byte, fieldNum uint32, val uint64) []byte {
	if val == 0 {
		return dst
	}
	dst = appendTag(dst, fieldNum, wireVarint)
	return binary.AppendUvarint(dst, val)
}

func appendBytesField(dst []byte, fieldNum uint32, payload []byte) []byte {
	if len(payload) == 0 {
		return dst
	}
	dst = appendTag(dst, fieldNum, wireBytes)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

// encodeGetTokenRequest 编码 clouddrive.GetTokenRequest (1=userName, 2=password, 3=totpCode)。
func encodeGetTokenRequest(userName, password, totpCode string) []byte {
	var b []byte
	b = appendStringField(b, 1, userName)
	b = appendStringField(b, 2, password)
	b = appendStringField(b, 3, totpCode)
	return b
}

// encodeListSubFileRequest 编码 clouddrive.ListSubFileRequest (1=path, 2=forceRefresh, 3=checkExpires)。
func encodeListSubFileRequest(remotePath string, forceRefresh bool) []byte {
	var b []byte
	b = appendStringField(b, 1, remotePath)
	b = appendBoolField(b, 2, forceRefresh)
	return b
}

// encodeGetDownloadURLPathRequest 编码 clouddrive.GetDownloadUrlPathRequest (1=path, 2=preview, 3=lazy_read, 4=get_direct_url)。
func encodeGetDownloadURLPathRequest(remotePath string, preview, lazyRead, getDirectURL bool) []byte {
	var b []byte
	b = appendStringField(b, 1, remotePath)
	b = appendBoolField(b, 2, preview)
	b = appendBoolField(b, 3, lazyRead)
	b = appendBoolField(b, 4, getDirectURL)
	return b
}

// --- Proto3 解码原语 ---

func readTag(b []byte) (fieldNum uint32, wireType uint32, n int, err error) {
	v, m := binary.Uvarint(b)
	if m <= 0 {
		return 0, 0, 0, errors.New("protobuf: 无效字段 tag")
	}
	fn := v >> 3
	if fn == 0 || fn > math.MaxUint32 {
		return 0, 0, 0, fmt.Errorf("protobuf: 非法字段号 %d", fn)
	}
	return uint32(fn), uint32(v & 7), m, nil
}

func readVarint(b []byte) (uint64, int, error) {
	v, m := binary.Uvarint(b)
	if m <= 0 {
		return 0, 0, errors.New("protobuf: 无效 varint")
	}
	return v, m, nil
}

func readBytes(b []byte) ([]byte, int, error) {
	l, m := binary.Uvarint(b)
	if m <= 0 {
		return nil, 0, errors.New("protobuf: 无效长度前缀")
	}
	if l > uint64(len(b)-m) {
		return nil, 0, errors.New("protobuf: 长度前缀越界")
	}
	end := m + int(l)
	return b[m:end], end, nil
}

func skipField(b []byte, wireType uint32) (int, error) {
	switch wireType {
	case wireVarint:
		_, m, err := readVarint(b)
		return m, err
	case wire64Bit:
		if len(b) < 8 {
			return 0, errors.New("protobuf: 64-bit 字段截断")
		}
		return 8, nil
	case wireBytes:
		_, m, err := readBytes(b)
		return m, err
	case wire32Bit:
		if len(b) < 4 {
			return 0, errors.New("protobuf: 32-bit 字段截断")
		}
		return 4, nil
	default:
		return 0, fmt.Errorf("protobuf: 不支持的 wire type %d", wireType)
	}
}

func decodeTimestampSeconds(b []byte) (int64, error) {
	var sec int64
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return 0, err
		}
		b = b[n:]
		if fn == 1 && wt == wireVarint {
			v, m, err := readVarint(b)
			if err != nil {
				return 0, err
			}
			sec = int64(v)
			b = b[m:]
			continue
		}
		m, err := skipField(b, wt)
		if err != nil {
			return 0, err
		}
		b = b[m:]
	}
	return sec, nil
}

func decodeSystemInfo(b []byte) (SystemInfo, error) {
	var out SystemInfo
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return out, err
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.IsLogin = v != 0
			b = b[m:]
		case fn == 2 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.UserName = string(s)
			b = b[m:]
		case fn == 3 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.SystemReady = v != 0
			b = b[m:]
		case fn == 4 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.SystemMessage = string(s)
			b = b[m:]
		case fn == 5 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.HasError = v != 0
			b = b[m:]
		default:
			m, err := skipField(b, wt)
			if err != nil {
				return out, err
			}
			b = b[m:]
		}
	}
	return out, nil
}

func decodeJWTToken(b []byte) (jwtTokenReply, error) {
	var out jwtTokenReply
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return out, err
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.Success = v != 0
			b = b[m:]
		case fn == 2 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.ErrorMessage = string(s)
			b = b[m:]
		case fn == 3 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.Token = string(s)
			b = b[m:]
		case fn == 4 && wt == wireBytes:
			sub, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			sec, err := decodeTimestampSeconds(sub)
			if err != nil {
				return out, err
			}
			out.ExpSeconds = sec
			b = b[m:]
		default:
			m, err := skipField(b, wt)
			if err != nil {
				return out, err
			}
			b = b[m:]
		}
	}
	return out, nil
}

func decodeStringMapEntry(b []byte) (string, string, error) {
	var k, v string
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return "", "", err
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return "", "", err
			}
			k = string(s)
			b = b[m:]
		case fn == 2 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return "", "", err
			}
			v = string(s)
			b = b[m:]
		default:
			m, err := skipField(b, wt)
			if err != nil {
				return "", "", err
			}
			b = b[m:]
		}
	}
	return k, v, nil
}

func decodeDownloadURLPathInfo(b []byte) (downloadURLPathInfo, error) {
	var out downloadURLPathInfo
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return out, err
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.DownloadURLPath = string(s)
			b = b[m:]
		case fn == 2 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.ExpiresIn = v
			b = b[m:]
		case fn == 3 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.DirectURL = string(s)
			b = b[m:]
		case fn == 4 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.UserAgent = string(s)
			b = b[m:]
		case fn == 5 && wt == wireBytes:
			sub, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			k, v, err := decodeStringMapEntry(sub)
			if err != nil {
				return out, err
			}
			if k != "" {
				if out.AdditionalHeaders == nil {
					out.AdditionalHeaders = make(map[string]string)
				}
				out.AdditionalHeaders[k] = v
			}
			b = b[m:]
		default:
			m, err := skipField(b, wt)
			if err != nil {
				return out, err
			}
			b = b[m:]
		}
	}
	return out, nil
}

func decodeCloudDriveFile(b []byte, depth int) (cdFile, error) {
	var out cdFile
	if depth > maxProtoDepth {
		return out, errors.New("protobuf: 嵌套层数超限")
	}
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return out, err
		}
		b = b[n:]
		switch {
		case fn == 1 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.ID = string(s)
			b = b[m:]
		case fn == 2 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.Name = string(s)
			b = b[m:]
		case fn == 3 && wt == wireBytes:
			s, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			out.FullPathName = string(s)
			b = b[m:]
		case fn == 4 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.Size = int64(v)
			b = b[m:]
		case fn == 5 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.FileType = int32(v)
			b = b[m:]
		case fn == 6 && wt == wireBytes:
			sub, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			sec, err := decodeTimestampSeconds(sub)
			if err != nil {
				return out, err
			}
			out.CreateTimeSec = sec
			b = b[m:]
		case fn == 7 && wt == wireBytes:
			sub, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			sec, err := decodeTimestampSeconds(sub)
			if err != nil {
				return out, err
			}
			out.WriteTimeSec = sec
			b = b[m:]
		case fn == 30 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.IsDirectory = v != 0
			b = b[m:]
		case fn == 36 && wt == wireVarint:
			v, m, err := readVarint(b)
			if err != nil {
				return out, err
			}
			out.IsForbidden = v != 0
			b = b[m:]
		case fn == 76 && wt == wireBytes:
			sub, m, err := readBytes(b)
			if err != nil {
				return out, err
			}
			info, err := decodeDownloadURLPathInfo(sub)
			if err != nil {
				return out, err
			}
			out.DownloadURLPath = &info
			b = b[m:]
		default:
			m, err := skipField(b, wt)
			if err != nil {
				return out, err
			}
			b = b[m:]
		}
	}
	return out, nil
}

func decodeSubFilesReply(b []byte) ([]cdFile, error) {
	var out []cdFile
	for len(b) > 0 {
		fn, wt, n, err := readTag(b)
		if err != nil {
			return nil, err
		}
		b = b[n:]
		if fn == 1 && wt == wireBytes {
			sub, m, err := readBytes(b)
			if err != nil {
				return nil, err
			}
			f, err := decodeCloudDriveFile(sub, 1)
			if err != nil {
				return nil, err
			}
			out = append(out, f)
			b = b[m:]
			continue
		}
		m, err := skipField(b, wt)
		if err != nil {
			return nil, err
		}
		b = b[m:]
	}
	return out, nil
}
