package health

var (
	Version   = "dev"
	Commit    = "none"
	BuildTime = "unknown"
)

type BuildInfo struct {
	Service   string `json:"service"`
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildTime string `json:"build_time"`
	Env       string `json:"env"`
}
