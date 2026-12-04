package config

import "strings"

// SplitList chuẩn hoá một field []string của config: tách từng phần tử theo dấu
// phẩy, bỏ khoảng trắng và phần tử rỗng. Env đi vào config dưới dạng MỘT chuỗi
// CSV (APP_SERVER__TRUSTED_PROXIES="10.0.0.0/8,127.0.0.1" → ["10.0.0.0/8,127.0.0.1"]),
// còn YAML là list — gọi SplitList để hai nguồn cho cùng kết quả.
func SplitList(items []string) []string {
	var out []string
	for _, item := range items {
		for _, p := range strings.Split(item, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}
