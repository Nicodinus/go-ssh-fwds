package app

import (
	"os"

	"go.yaml.in/yaml/v4"
)

type YamlConfig struct {
	LogLevel string `yaml:"log_level,omitempty"`
	Servers  []struct {
		User string `yaml:"user"`
		Host string `yaml:"host"`
		Port uint16 `yaml:",omitempty"`

		Forwards []struct {
			Type          string `yaml:",omitempty"`
			LocalAddress  string `yaml:"local"`
			RemoteAddress string `yaml:"remote"`
		} `yaml:"forwards"`

		Execute struct {
			Command     string `yaml:"command"`
			IntervalSec uint32 `yaml:"interval"`
			TimeoutSec  uint32 `yaml:"timeout"`
		} `yaml:"execute"`

		PrivateKeyPath       string `yaml:"key"`
		ConnectTimeoutSec    uint32 `yaml:"connect_timeout,omitempty"`
		ReconnectIntervalSec uint32 `yaml:"reconnect_interval,omitempty"`
	} `yaml:"servers"`
}

func ParseConfigFromYaml(configFile string) (*YamlConfig, error) {

	configBytes, err := os.ReadFile(configFile)
	if err != nil {
		return nil, err
	}

	var config YamlConfig

	err = yaml.Unmarshal(configBytes, &config)
	if err != nil {
		return nil, err
	}

	if len(config.LogLevel) < 1 {
		config.LogLevel = "info"
	}

	for serverIndex, server := range config.Servers {

		if server.Port == 0 {
			config.Servers[serverIndex].Port = 22
		}

		if len(server.Execute.Command) < 1 {
			config.Servers[serverIndex].Execute.Command = "ls -lsa ./"
		}

		if server.Execute.IntervalSec < 1 {
			config.Servers[serverIndex].Execute.IntervalSec = 1
		}

		if server.Execute.TimeoutSec < 1 {
			config.Servers[serverIndex].Execute.TimeoutSec = 1
		}

		for forwardIndex, forward := range server.Forwards {

			if len(forward.Type) < 1 {
				config.Servers[serverIndex].Forwards[forwardIndex].Type = "tcp"
			}

		}

	}

	return &config, nil
}
