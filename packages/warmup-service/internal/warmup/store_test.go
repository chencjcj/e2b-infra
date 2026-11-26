package warmup

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupStore(t *testing.T) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Skipf("miniredis failed to start (e.g. no network/socket): %v", err)
	}
	t.Cleanup(mr.Close)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewStore(client), mr
}

func TestStore_AddToPool_GetPoolSize_PopFromPool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	err := store.AddToPool(ctx, "apiKey1", "node", "sandbox-1", time.Now().Add(time.Hour))
	require.NoError(t, err)
	err = store.AddToPool(ctx, "apiKey1", "node", "sandbox-2", time.Now().Add(2*time.Hour))
	require.NoError(t, err)

	size, err := store.GetPoolSize(ctx, "apiKey1", "node")
	require.NoError(t, err)
	assert.Equal(t, 2, size)

	sandboxID, endTime, err := store.PopFromPool(ctx, "apiKey1", "node")
	require.NoError(t, err)
	assert.NotEmpty(t, sandboxID)
	assert.False(t, endTime.IsZero())
	size, err = store.GetPoolSize(ctx, "apiKey1", "node")
	require.NoError(t, err)
	assert.Equal(t, 1, size)

	sandboxID2, _, err := store.PopFromPool(ctx, "apiKey1", "node")
	require.NoError(t, err)
	assert.NotEmpty(t, sandboxID2)
	_, _, err = store.PopFromPool(ctx, "apiKey1", "node")
	assert.ErrorIs(t, err, ErrPoolEmpty)
}

func TestStore_PoolIsolationByAPIKey(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	require.NoError(t, store.AddToPool(ctx, "keyA", "node", "sandbox-a", time.Now().Add(time.Hour)))
	require.NoError(t, store.AddToPool(ctx, "keyB", "node", "sandbox-b", time.Now().Add(time.Hour)))

	sizeA, _ := store.GetPoolSize(ctx, "keyA", "node")
	sizeB, _ := store.GetPoolSize(ctx, "keyB", "node")
	assert.Equal(t, 1, sizeA)
	assert.Equal(t, 1, sizeB)

	id, _, err := store.PopFromPool(ctx, "keyA", "node")
	require.NoError(t, err)
	assert.Equal(t, "sandbox-a", id)
	_, _, err = store.PopFromPool(ctx, "keyB", "node")
	require.NoError(t, err)
}

func TestStore_EmptyPool_PopReturnsErrPoolEmpty(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	_, _, err := store.PopFromPool(ctx, "any", "node")
	assert.ErrorIs(t, err, ErrPoolEmpty)
}

func TestStore_TryLock_ReleaseLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	token, ok, err := store.TryLock(ctx, "key1", "node", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.NotEmpty(t, token)

	_, ok2, err := store.TryLock(ctx, "key1", "node", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok2)

	require.NoError(t, store.ReleaseLock(ctx, "key1", "node", token))
	_, ok3, err := store.TryLock(ctx, "key1", "node", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok3)
}

func TestStore_MarkSandboxReady_GetSandboxReadyStatus(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	require.NoError(t, store.AddToPool(ctx, "key1", "node", "sb-1", time.Now().Add(time.Hour)))

	ready, err := store.GetSandboxReadyStatus(ctx, "sb-1")
	require.NoError(t, err)
	assert.False(t, ready)

	require.NoError(t, store.MarkSandboxReady(ctx, "sb-1"))
	ready, err = store.GetSandboxReadyStatus(ctx, "sb-1")
	require.NoError(t, err)
	assert.True(t, ready)
}

func TestStore_GetSandboxReadyStatus_NotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	_, err := store.GetSandboxReadyStatus(ctx, "nonexistent")
	assert.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestStore_MarkSandboxReady_NotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	err := store.MarkSandboxReady(ctx, "nonexistent")
	assert.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestStore_GetSandboxTTL(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)
	end := time.Now().Add(time.Hour)
	require.NoError(t, store.AddToPool(ctx, "myKey", "python3", "sb-ttl", end))

	apiKey, templateID, endTime, err := store.GetSandboxTTL(ctx, "sb-ttl")
	require.NoError(t, err)
	assert.Equal(t, "myKey", apiKey)
	assert.Equal(t, "python3", templateID)
	assert.True(t, endTime.Unix() > 0)
}

func TestStore_GetSandboxTTL_NotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)

	_, _, _, err := store.GetSandboxTTL(ctx, "nonexistent")
	assert.ErrorIs(t, err, ErrSandboxNotFound)
}

func TestStore_GetAllSandboxIDs_GetAllSandboxInfos(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)
	now := time.Now()
	require.NoError(t, store.AddToPool(ctx, "k", "t", "s1", now.Add(time.Hour)))
	require.NoError(t, store.AddToPool(ctx, "k", "t", "s2", now.Add(2*time.Hour)))

	ids, err := store.GetAllSandboxIDs(ctx, "k", "t")
	require.NoError(t, err)
	assert.Len(t, ids, 2)
	assert.Contains(t, ids, "s1")
	assert.Contains(t, ids, "s2")

	infos, err := store.GetAllSandboxInfos(ctx, "k", "t")
	require.NoError(t, err)
	assert.Len(t, infos, 2)
	for _, info := range infos {
		assert.Contains(t, []string{"s1", "s2"}, info.SandboxID)
		assert.True(t, info.ExpiresIn > 0)
	}
}

func TestStore_ClearPool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := setupStore(t)
	require.NoError(t, store.AddToPool(ctx, "k", "t", "s1", time.Now().Add(time.Hour)))

	sandboxIDs, err := store.ClearPool(ctx, "k", "t")
	require.NoError(t, err)
	assert.Len(t, sandboxIDs, 1)
	assert.Equal(t, "s1", sandboxIDs[0])

	size, _ := store.GetPoolSize(ctx, "k", "t")
	assert.Equal(t, 0, size)
}

func TestStore_NilRedis_ReturnsError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := NewStore(nil)

	_, _, err := store.TryLock(ctx, "k", "t", time.Minute)
	assert.Error(t, err)

	err = store.AddToPool(ctx, "k", "t", "s", time.Now())
	assert.Error(t, err)

	_, _, err = store.PopFromPool(ctx, "k", "t")
	assert.Error(t, err)

	_, err = store.GetPoolSize(ctx, "k", "t")
	assert.Error(t, err)
}
