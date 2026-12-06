package jobbuilder

import (
	"strings"
	"testing"
)

func TestLoadConfig__DefaultsTheCarrierRuntimeSet(t *testing.T) {
	cfg, err := LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := strings.Join(cfg.ClientLibcs, ","); got != DefaultClientLibcs {
		t.Fatalf("ClientLibcs = %q, want %q", got, DefaultClientLibcs)
	}
}

func TestLoadConfig__ReadsTheCarrierRuntimeSetInPreferenceOrder(t *testing.T) {
	cfg, err := LoadConfig(func(key string) string {
		if key == EnvJobClientLibcs {
			return " Musl , glibc ,musl"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if got := strings.Join(cfg.ClientLibcs, ","); got != "musl,glibc" {
		t.Fatalf("ClientLibcs = %q, want the preference order with duplicates dropped", got)
	}
}

func TestLoadConfig__RefusesAnEmptyRuntimeFamily(t *testing.T) {
	_, err := LoadConfig(func(key string) string {
		if key == EnvJobClientLibcs {
			return "glibc,"
		}
		return ""
	})
	if err == nil {
		t.Fatal("an empty runtime family was accepted")
	}
}
