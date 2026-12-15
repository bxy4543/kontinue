package config

import (
	"flag"
	"os"
)

// EnvString registers an overridable flag without printing credentials from
// the environment in the flag set's default values or help output.
func EnvString(flags *flag.FlagSet, name, usage, variable string) *string {
	value := flags.String(name, "", usage)
	*value = os.Getenv(variable)
	return value
}

func RedisURL(flags *flag.FlagSet) *string {
	return EnvString(flags, "redis-url", "Redis connection URL (REDIS_URL)", "REDIS_URL")
}
