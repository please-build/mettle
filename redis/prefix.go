package redis

import (
	"context"
	"strings"

	"github.com/go-redis/redis/v8"
)

// prefixHook prepends a fixed prefix to the keys of every command.
type prefixHook struct {
	prefix string
}

func (h prefixHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	h.rewrite(cmd)
	return ctx, nil
}

func (h prefixHook) AfterProcess(context.Context, redis.Cmder) error { return nil }

func (h prefixHook) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	for _, cmd := range cmds {
		h.rewrite(cmd)
	}
	return ctx, nil
}

func (h prefixHook) AfterProcessPipeline(context.Context, []redis.Cmder) error { return nil }

// rewrite prefixes the key arguments of cmd in place.
func (h prefixHook) rewrite(cmd redis.Cmder) {
	args := cmd.Args()
	if len(args) < 2 {
		return
	}
	name, ok := args[0].(string)
	if !ok {
		return
	}
	switch strings.ToLower(name) {
	case "get", "set", "exists", "mget", "del", "unlink":
		// Every argument after the command name is a key (SET's remaining arguments are
		// values and options, so only the first is a key).
		end := len(args)
		if strings.EqualFold(name, "set") {
			end = 2
		}
		for i := 1; i < end; i++ {
			h.apply(args, i)
		}
	case "mset":
		for i := 1; i < len(args); i += 2 {
			h.apply(args, i)
		}
	}
}

func (h prefixHook) apply(args []interface{}, i int) {
	if key, ok := args[i].(string); ok {
		args[i] = h.prefix + key
	}
}
