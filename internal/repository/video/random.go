package video

import (
	"crypto/rand"
	"encoding/hex"
)

// randHex 生成 n*2 位十六进制随机字符串。
func randHex(n int) string {
	b := make([]byte, n)

	rand.Read(b)

	return hex.EncodeToString(b)
}
