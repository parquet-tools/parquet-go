package s3

import (
	"context"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	// Missing shared files and no selected profile load as an empty shared configuration, so a developer's profiles cannot break config loading.
	for _, name := range []string{"AWS_PROFILE", "AWS_DEFAULT_PROFILE"} {
		if err := os.Unsetenv(name); err != nil {
			panic(err)
		}
	}
	for _, name := range []string{"AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"} {
		if err := os.Setenv(name, "/nonexistent/parquet-go-test-aws"); err != nil {
			panic(err)
		}
	}
	os.Exit(m.Run())
}

func TestGetConfig(t *testing.T) {
	cfg, err := getConfig(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, cfg.DefaultsMode)
	require.NotEmpty(t, cfg.AccountIDEndpointMode)
}

func TestConstructorConfigContext(t *testing.T) {
	original := getConfig
	t.Cleanup(func() { getConfig = original })
	for _, open := range []func(context.Context) error{
		func(ctx context.Context) error { _, err := NewReader(ctx, "b", "k"); return err },
		func(ctx context.Context) error { _, err := NewWriter(ctx, "b", "k"); return err },
	} {
		ctx, cancel := context.WithCancel(t.Context())
		getConfig = func(got context.Context) (aws.Config, error) {
			require.Same(t, ctx, got)
			cancel()
			return aws.Config{}, got.Err()
		}
		require.ErrorIs(t, open(ctx), context.Canceled)
		cancel()
	}
	_, err := original(t.Context())
	require.NoError(t, err)
}

func TestIsNil(t *testing.T) {
	var nilPtr *int
	var nilMap map[string]int
	var nilSlice []int
	var nilFunc func()
	var nilChan chan int
	n := 1
	testCases := map[string]struct {
		v    any
		want bool
	}{
		"untyped-nil":   {v: nil, want: true},
		"typed-nil-ptr": {v: nilPtr, want: true},
		"nil-map":       {v: nilMap, want: true},
		"nil-slice":     {v: nilSlice, want: true},
		"nil-func":      {v: nilFunc, want: true},
		"nil-chan":      {v: nilChan, want: true},
		"non-nil-ptr":   {v: &n, want: false},
		"non-nil-map":   {v: map[string]int{}, want: false},
		"value-type":    {v: struct{}{}, want: false},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, isNil(tc.v))
		})
	}
}
