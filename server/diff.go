package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
)

// unifiedDiff 用 git diff 生成统一差异；二进制直接说明不提供文本对比
func unifiedDiff(oldB, newB []byte) (string, error) {
	if isBinary(oldB) || isBinary(newB) {
		return "（二进制文件，不做文本对比）\n", nil
	}
	dir, err := os.MkdirTemp("", "obsync-diff-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)

	if err := os.WriteFile(filepath.Join(dir, "old"), oldB, 0o644); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(dir, "new"), newB, 0o644); err != nil {
		return "", err
	}

	cmd := exec.Command("git", "diff", "--no-index", "--unified=3", "--no-color", "old", "new")
	cmd.Dir = dir
	var out bytes.Buffer
	cmd.Stdout = &out
	// 有差异时 git diff 返回 1，这是正常情况，不当错误
	_ = cmd.Run()
	if out.Len() == 0 {
		return "（两个版本内容相同）\n", nil
	}
	return out.String(), nil
}
