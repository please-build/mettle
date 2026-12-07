package redis

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestKeyPrefix checks that a configured prefix is applied to the keys of single commands and
// pipelines, as seen by the underlying redis server, while reads through the client round-trip.
func TestKeyPrefix(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix string
		want   []string
	}{
		{
			name:   "no prefix",
			prefix: "",
			want:   []string{"a", "b", "c"},
		},
		{
			name:   "with prefix",
			prefix: "test:",
			want:   []string{"test:a", "test:b", "test:c"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			client, _ := Opts{URL: mr.Addr(), MaxSize: DefaultMaxSize, KeyPrefix: tc.prefix}.Clients()
			ctx := context.Background()

			require.NoError(t, client.Set(ctx, "a", "1", 0).Err())
			require.NoError(t, client.MSet(ctx, "b", "2").Err())
			_, err := client.Pipelined(ctx, func(p redis.Pipeliner) error {
				return p.Set(ctx, "c", "3", 0).Err()
			})
			require.NoError(t, err)

			assert.ElementsMatch(t, tc.want, mr.Keys())
			assert.Equal(t, "1", client.Get(ctx, "a").Val())
			assert.Equal(t, []interface{}{"1", "2", "3"}, client.MGet(ctx, "a", "b", "c").Val())
			assert.Equal(t, int64(3), client.Exists(ctx, "a", "b", "c").Val())
		})
	}
}
