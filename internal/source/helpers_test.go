package source

import (
	"bytes"
	"errors"
	"net/url"
	"strings"
	"testing"

	"github.com/Moxi007/StrmSync/internal/config"
)

func TestCopyBoundedNeverWritesPastLimit(t *testing.T) {
	var buf bytes.Buffer
	n, err := CopyBounded(&buf, strings.NewReader("1234567890"), 5)
	if err == nil {
		t.Fatal("输入超过上限时 CopyBounded 必须返回错误")
	}
	if n != 5 || buf.Len() != 5 || buf.String() != "12345" {
		t.Fatalf("超限时绝不可写出第 maxBytes+1 字节: n=%d len=%d body=%q", n, buf.Len(), buf.String())
	}

	buf.Reset()
	n, err = CopyBounded(&buf, strings.NewReader("12345"), 5)
	if err != nil || n != 5 || buf.String() != "12345" {
		t.Fatalf("恰好等于上限应成功: n=%d body=%q err=%v", n, buf.String(), err)
	}
}

func TestSanitizeNetErrorStripsSignedURLQueryFragmentAndUserinfo(t *testing.T) {
	ue := &url.Error{
		Op:  "Get",
		URL: "https://alice:topsecret@cdn.example.test/d/movie.nfo?sign=sig-999&token=tok-888#frag-777",
		Err: errors.New("dial tcp: connection refused (see https://u:p@mirror.example.test/x?auth=abc#sec)"),
	}
	got := SanitizeNetError(ue, "extra-pass")
	for _, leak := range []string{"alice", "topsecret", "sig-999", "tok-888", "frag-777", "u:p", "auth=abc", "#sec"} {
		if strings.Contains(got, leak) {
			t.Fatalf("SanitizeNetError 泄露了敏感 URL 片段 %q: %s", leak, got)
		}
	}
	if !strings.Contains(got, "https://cdn.example.test/d/movie.nfo") {
		t.Fatalf("脱敏后应保留安全主机与路径用于排障: %s", got)
	}

	// 大写协议 HTTPS:// 与包含控制字符的畸形签名 URL 也必须彻底剥离 query、fragment、userinfo
	malformed := "HTTPS://bob:malpass@cdn.example.test/bad\x7fpath?sign=mal-sig-123#mal-frag"
	_, parseErr := url.Parse(malformed)
	if parseErr == nil {
		t.Fatal("前置条件失败：畸形 URL 应导致 url.Parse 报错")
	}
	gotMal := SanitizeNetError(parseErr)
	for _, leak := range []string{"bob", "malpass", "mal-sig-123", "mal-frag"} {
		if strings.Contains(gotMal, leak) {
			t.Fatalf("畸形签名 URL 脱敏泄露 %q: %s", leak, gotMal)
		}
	}
	upperText := SanitizeURLsInText("upstream redirect HTTPS://u2:p2@dl.example.test/x?token=upper-tok#upper-frag failed")
	for _, leak := range []string{"u2", "p2", "upper-tok", "upper-frag"} {
		if strings.Contains(upperText, leak) {
			t.Fatalf("大写协议内联 URL 未脱敏 %q: %s", leak, upperText)
		}
	}
}

func TestEntryFilterSubtitleOnlyAndMetadataOnly(t *testing.T) {
	subOnly := &config.TaskConfig{
		Extensions:         []string{".mkv"},
		SyncMetadata:       false,
		MetadataExtensions: []string{".nfo", ".jpg"},
		SyncSubtitles:      true,
		SubtitleExtensions: []string{".srt", ".ass"},
		MetadataBlacklist:  []string{"sample"},
	}
	f := NewEntryFilter(subOnly)
	if _, isMeta := f.ClassifyFile("movie.nfo", "Movies/movie.nfo", 100); isMeta {
		t.Fatal("仅开启字幕同步时不应匹配 .nfo")
	}
	if _, isMeta := f.ClassifyFile("movie.zh.srt", "Movies/movie.zh.srt", 100); !isMeta {
		t.Fatal("仅开启字幕同步时应匹配 .srt")
	}
	if _, isMeta := f.ClassifyFile("movie.sample.srt", "Movies/movie.sample.srt", 100); isMeta {
		t.Fatal("命中共享黑名单的字幕不应匹配")
	}

	metaOnly := &config.TaskConfig{
		Extensions:         []string{".mkv"},
		SyncMetadata:       true,
		MetadataExtensions: []string{".nfo"},
		SyncSubtitles:      false,
		SubtitleExtensions: []string{".srt"},
	}
	f2 := NewEntryFilter(metaOnly)
	if _, isMeta := f2.ClassifyFile("movie.nfo", "Movies/movie.nfo", 100); !isMeta {
		t.Fatal("仅开启元数据同步时应匹配 .nfo")
	}
	if _, isMeta := f2.ClassifyFile("movie.srt", "Movies/movie.srt", 100); isMeta {
		t.Fatal("仅开启元数据同步时不应匹配 .srt")
	}
}
