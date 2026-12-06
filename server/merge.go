package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// mergeTimeout 是单次 git merge-file 的上限，避免坏仓库/超大文件把同步请求永久挂住。
const mergeTimeout = 30 * time.Second

// isBinary 用前 8KB 里是否有 NUL 判断，够用且不误判 UTF-8 中文
func isBinary(b []byte) bool {
	n := len(b)
	if n > 8192 {
		n = 8192
	}
	return bytes.IndexByte(b[:n], 0) >= 0
}

// normalizeText 把跨平台差异抹平：去掉行首 BOM，CRLF/CR 统一为 LF。
// 只对文本调用；二进制不能走这里，否则会改坏内容。
func normalizeText(b []byte) []byte {
	b = bytes.TrimPrefix(b, []byte{0xEF, 0xBB, 0xBF})
	b = bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
	b = bytes.ReplaceAll(b, []byte("\r"), []byte("\n"))
	return b
}

// threeWayMerge 以 base 为共同祖先，把 ours（服务端当前）和 theirs（客户端上传）合并。
// 返回合并内容与冲突段数；err 非空表示没法合并（git 不在 PATH、超时、或 git 自身报错）。
func threeWayMerge(ours, base, theirs []byte) ([]byte, int, error) {
	// 跨 Windows/iOS 的 CRLF/LF、BOM 差异不是内容修改；先归一化再合并。
	// 调用方在 store.go 里已排除二进制，这里只处理文本。
	ours = normalizeText(ours)
	base = normalizeText(base)
	theirs = normalizeText(theirs)

	// 纯换行/纯 BOM 差异直接走快路径，不产生冲突段。
	if bytes.Equal(theirs, base) {
		return ours, 0, nil
	}
	if bytes.Equal(ours, base) {
		return theirs, 0, nil
	}
	if bytes.Equal(theirs, ours) {
		return ours, 0, nil
	}

	dir, err := os.MkdirTemp("", "obsync-merge-")
	if err != nil {
		return nil, 0, err
	}
	defer os.RemoveAll(dir)

	op := filepath.Join(dir, "ours")
	bp := filepath.Join(dir, "base")
	tp := filepath.Join(dir, "theirs")
	for _, w := range []struct {
		p string
		d []byte
	}{{op, ours}, {bp, base}, {tp, theirs}} {
		if err := os.WriteFile(w.p, w.d, 0o644); err != nil {
			return nil, 0, err
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), mergeTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "git", "merge-file", "-p", "--diff3",
		"-L", "server", "-L", "base", "-L", "device", op, bp, tp)
	var out, errb bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &errb
	err = cmd.Run()
	if err == nil {
		return out.Bytes(), 0, nil
	}
	// 超时先判：进程被 CommandContext 杀掉后 ExitCode 是 -1，不能当成普通错误
	if ctx.Err() == context.DeadlineExceeded {
		return nil, 0, fmt.Errorf("git merge-file 超过 %d 秒未完成，已放弃合并", int(mergeTimeout.Seconds()))
	}
	if ee, ok := err.(*exec.ExitError); ok {
		code := ee.ExitCode()
		// git merge-file 的退出码就是冲突段数（1..127 表示冲突数）
		if code > 0 && code < 128 {
			return out.Bytes(), code, nil
		}
	}
	if s := strings.TrimSpace(errb.String()); s != "" {
		return nil, 0, fmt.Errorf("git merge-file 执行失败: %v（%s）", err, s)
	}
	return nil, 0, fmt.Errorf("git merge-file 执行失败: %w", err)
}
