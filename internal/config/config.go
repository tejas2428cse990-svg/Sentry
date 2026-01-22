package config

// Default configuration constants
const (
	// Segment configuration
	DefaultSegmentBytes       int64 = 1073741824 // 1 GB
	DefaultIndexMaxBytes      int64 = 10485760   // 10 MB
	DefaultIndexIntervalBytes int64 = 4096       // 4 KB

	// Server configuration
	DefaultBrokerPort = ":9092"
	DefaultDataDir    = "./data"
	DefaultBrokerID   = "broker-1"
)

type StreamConfig struct {
	Log LogConfig `yaml:"log"`
}

type LogConfig struct {
	SegmentBytes       int64 `yaml:"segment_bytes"`
	IndexIntervalBytes int64 `yaml:"index_interval_bytes"`
	IndexMaxBytes      int64 `yaml:"index_max_bytes"`
}

type TopicConfig struct {
	NumPartitions int64
}
