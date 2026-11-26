package warmup

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const (
	keyPrefixPool  = "warmup:pool:"
	keyPrefixTTL   = "warmup:ttl:"
	keyPrefixLock  = "warmup:lock:"
	keyPrefixStats = "warmup:stats:"
)

type Store struct {
	redisClient redis.UniversalClient
}

const maxPopAttempts = 5

func NewStore(redisClient redis.UniversalClient) *Store {
	return &Store{
		redisClient: redisClient,
	}
}

func (s *Store) getPoolKey(apiKey, templateID string) string {
	if apiKey == "" {
		return keyPrefixPool + templateID
	}
	return keyPrefixPool + apiKey + ":" + templateID
}

func (s *Store) getTTLKey(sandboxID string) string {
	return keyPrefixTTL + sandboxID
}

func (s *Store) getLockKey(apiKey, templateID string) string {
	if apiKey == "" {
		return keyPrefixLock + templateID
	}
	return keyPrefixLock + apiKey + ":" + templateID
}

func (s *Store) getStatsKey(apiKey, templateID string) string {
	if apiKey == "" {
		return keyPrefixStats + templateID
	}
	return keyPrefixStats + apiKey + ":" + templateID
}

func (s *Store) TryLock(ctx context.Context, apiKey, templateID string, timeout time.Duration) (token string, locked bool, err error) {
	if s.redisClient == nil {
		return "", false, fmt.Errorf("redis client is not initialized")
	}

	lockKey := s.getLockKey(apiKey, templateID)
	token = uuid.New().String()
	result, err := s.redisClient.SetNX(ctx, lockKey, token, timeout).Result()
	if err != nil {
		return "", false, fmt.Errorf("failed to acquire lock: %w", err)
	}

	return token, result, nil
}

func (s *Store) ReleaseLock(ctx context.Context, apiKey, templateID, token string) error {
	if s.redisClient == nil {
		return nil
	}
	if token == "" {
		return nil
	}

	lockKey := s.getLockKey(apiKey, templateID)
	releaseScript := `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`
	return s.redisClient.Eval(ctx, releaseScript, []string{lockKey}, token).Err()
}

func (s *Store) AddToPool(ctx context.Context, apiKey, templateID string, sandboxID string, endTime time.Time) error {
	if s.redisClient == nil {
		return fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	ttlKey := s.getTTLKey(sandboxID)

	pipe := s.redisClient.Pipeline()

	pipe.ZAdd(ctx, poolKey, redis.Z{
		Score:  float64(endTime.Unix()),
		Member: sandboxID,
	})

	pipe.HSet(ctx, ttlKey,
		"end_time", endTime.Format(time.RFC3339),
		"template_id", templateID,
		"api_key", apiKey,
		"created_at", time.Now().Format(time.RFC3339),
		"ready", "false",
	)

	pipe.HIncrBy(ctx, s.getStatsKey(apiKey, templateID), "available", 1)

	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("failed to add sandbox to pool: %w", err)
	}

	return nil
}

func (s *Store) PopFromPool(ctx context.Context, apiKey, templateID string) (sandboxID string, endTime time.Time, err error) {
	if s.redisClient == nil {
		return "", time.Time{}, fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	for attempt := 0; attempt < maxPopAttempts; attempt++ {
		now := time.Now().Unix()

		members, err := s.redisClient.ZRangeByScoreWithScores(ctx, poolKey, &redis.ZRangeBy{
			Min: fmt.Sprintf("(%d", now),
			Max: "+inf",
		}).Result()
		if err != nil {
			if err == redis.Nil {
				return "", time.Time{}, ErrPoolEmpty
			}
			return "", time.Time{}, fmt.Errorf("failed to get sandboxes from pool: %w", err)
		}
		if len(members) == 0 {
			return "", time.Time{}, ErrPoolEmpty
		}

		var readySandboxID string
		var readyEndTime time.Time
		var earliestSandboxID string
		var earliestEndTime time.Time
		var earliestCreatedAt time.Time
		earliestFound := false

		for _, member := range members {
			sandboxID := member.Member.(string)
			endTimeUnix := int64(member.Score)
			ttlKey := s.getTTLKey(sandboxID)

			ready, err := s.redisClient.HGet(ctx, ttlKey, "ready").Result()
			if err != nil && err != redis.Nil {
				continue
			}
			createdAtStr, err := s.redisClient.HGet(ctx, ttlKey, "created_at").Result()
			if err != nil && err != redis.Nil {
				continue
			}

			if ready == "true" {
				if readySandboxID == "" {
					readySandboxID = sandboxID
					readyEndTime = time.Unix(endTimeUnix, 0)
				}
			} else if createdAtStr != "" {
				createdAt, parseErr := time.Parse(time.RFC3339, createdAtStr)
				if parseErr == nil && (!earliestFound || createdAt.Before(earliestCreatedAt)) {
					earliestSandboxID = sandboxID
					earliestEndTime = time.Unix(endTimeUnix, 0)
					earliestCreatedAt = createdAt
					earliestFound = true
				}
			}
		}

		var selectedSandboxID string
		var selectedEndTime time.Time
		if readySandboxID != "" {
			selectedSandboxID = readySandboxID
			selectedEndTime = readyEndTime
		} else if earliestFound {
			selectedSandboxID = earliestSandboxID
			selectedEndTime = earliestEndTime
		} else {
			return "", time.Time{}, ErrPoolEmpty
		}

		removed, err := s.redisClient.ZRem(ctx, poolKey, selectedSandboxID).Result()
		if err != nil {
			return "", time.Time{}, fmt.Errorf("failed to remove sandbox from pool: %w", err)
		}
		if removed == 0 {
			// Another concurrent caller already popped this sandbox; retry selection.
			continue
		}

		pipe := s.redisClient.Pipeline()
		pipe.Del(ctx, s.getTTLKey(selectedSandboxID))
		pipe.HIncrBy(ctx, s.getStatsKey(apiKey, templateID), "available", -1)
		if _, err := pipe.Exec(ctx); err != nil {
			_ = s.redisClient.ZAdd(ctx, poolKey, redis.Z{
				Score:  float64(selectedEndTime.Unix()),
				Member: selectedSandboxID,
			}).Err()
			return "", time.Time{}, fmt.Errorf("failed to finalize sandbox pop: %w", err)
		}

		return selectedSandboxID, selectedEndTime, nil
	}

	return "", time.Time{}, ErrPoolEmpty
}

func (s *Store) GetSandboxTTL(ctx context.Context, sandboxID string) (apiKey, templateID string, endTime time.Time, err error) {
	if s.redisClient == nil {
		return "", "", time.Time{}, fmt.Errorf("redis client is not initialized")
	}

	ttlKey := s.getTTLKey(sandboxID)
	data, err := s.redisClient.HGetAll(ctx, ttlKey).Result()
	if err != nil {
		return "", "", time.Time{}, fmt.Errorf("failed to get TTL: %w", err)
	}

	if len(data) == 0 {
		return "", "", time.Time{}, ErrSandboxNotFound
	}

	apiKey = data["api_key"]
	templateID = data["template_id"]
	endTimeStr := data["end_time"]

	endTime, err = time.Parse(time.RFC3339, endTimeStr)
	if err != nil {
		return "", "", time.Time{}, fmt.Errorf("failed to parse end_time: %w", err)
	}

	return apiKey, templateID, endTime, nil
}

func (s *Store) GetSandboxReadyStatus(ctx context.Context, sandboxID string) (bool, error) {
	if s.redisClient == nil {
		return false, fmt.Errorf("redis client is not initialized")
	}

	ttlKey := s.getTTLKey(sandboxID)
	ready, err := s.redisClient.HGet(ctx, ttlKey, "ready").Result()
	if err != nil {
		if err == redis.Nil {
			return false, ErrSandboxNotFound
		}
		return false, fmt.Errorf("failed to get ready status: %w", err)
	}

	return ready == "true", nil
}

func (s *Store) MarkSandboxReady(ctx context.Context, sandboxID string) error {
	if s.redisClient == nil {
		return fmt.Errorf("redis client is not initialized")
	}

	ttlKey := s.getTTLKey(sandboxID)

	exists, err := s.redisClient.Exists(ctx, ttlKey).Result()
	if err != nil {
		return fmt.Errorf("failed to check sandbox existence: %w", err)
	}
	if exists == 0 {
		return ErrSandboxNotFound
	}

	err = s.redisClient.HSet(ctx, ttlKey, "ready", "true").Err()
	if err != nil {
		return fmt.Errorf("failed to mark sandbox as ready: %w", err)
	}

	return nil
}

func (s *Store) DeleteSandbox(ctx context.Context, apiKey, templateID, sandboxID string) error {
	if s.redisClient == nil {
		return nil
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	ttlKey := s.getTTLKey(sandboxID)

	pipe := s.redisClient.Pipeline()
	pipe.ZRem(ctx, poolKey, sandboxID)
	pipe.Del(ctx, ttlKey)
	pipe.HIncrBy(ctx, s.getStatsKey(apiKey, templateID), "available", -1)

	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) UpdateSandboxEndTime(ctx context.Context, apiKey, templateID, sandboxID string, newEndTime time.Time) error {
	if s.redisClient == nil {
		return fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	ttlKey := s.getTTLKey(sandboxID)

	pipe := s.redisClient.Pipeline()
	pipe.ZAdd(ctx, poolKey, redis.Z{
		Score:  float64(newEndTime.Unix()),
		Member: sandboxID,
	})
	pipe.HSet(ctx, ttlKey, "end_time", newEndTime.Format(time.RFC3339))

	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) GetPoolSize(ctx context.Context, apiKey, templateID string) (int, error) {
	if s.redisClient == nil {
		return 0, fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	now := time.Now().Unix()

	count, err := s.redisClient.ZCount(ctx, poolKey, fmt.Sprintf("(%d", now), "+inf").Result()
	if err != nil {
		return 0, err
	}

	return int(count), nil
}

func (s *Store) GetAllSandboxIDs(ctx context.Context, apiKey, templateID string) ([]string, error) {
	if s.redisClient == nil {
		return nil, fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	now := time.Now().Unix()

	members, err := s.redisClient.ZRangeByScore(ctx, poolKey, &redis.ZRangeBy{
		Min: fmt.Sprintf("(%d", now),
		Max: "+inf",
	}).Result()
	if err != nil {
		return nil, err
	}

	return members, nil
}

type SandboxInfo struct {
	SandboxID string    `json:"sandbox_id"`
	EndTime   time.Time `json:"end_time"`
	ExpiresIn int64     `json:"expires_in"`
}

func (s *Store) GetAllSandboxInfos(ctx context.Context, apiKey, templateID string) ([]SandboxInfo, error) {
	if s.redisClient == nil {
		return nil, fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	now := time.Now().Unix()

	members, err := s.redisClient.ZRangeByScoreWithScores(ctx, poolKey, &redis.ZRangeBy{
		Min: fmt.Sprintf("(%d", now),
		Max: "+inf",
	}).Result()
	if err != nil {
		return nil, err
	}

	infos := make([]SandboxInfo, 0, len(members))
	for _, member := range members {
		endTime := time.Unix(int64(member.Score), 0)
		expiresIn := int64(member.Score) - now
		if expiresIn < 0 {
			expiresIn = 0
		}

		infos = append(infos, SandboxInfo{
			SandboxID: member.Member.(string),
			EndTime:   endTime,
			ExpiresIn: expiresIn,
		})
	}

	return infos, nil
}

func (s *Store) RemoveSandboxFromPool(ctx context.Context, apiKey, templateID, sandboxID string) error {
	if s.redisClient == nil {
		return fmt.Errorf("redis client is not initialized")
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	statsKey := s.getStatsKey(apiKey, templateID)

	pipe := s.redisClient.Pipeline()
	pipe.ZRem(ctx, poolKey, sandboxID)
	pipe.HIncrBy(ctx, statsKey, "available", -1)

	_, err := pipe.Exec(ctx)
	return err
}

func (s *Store) CleanExpiredSandboxes(ctx context.Context, apiKey, templateID string) error {
	if s.redisClient == nil {
		return nil
	}

	poolKey := s.getPoolKey(apiKey, templateID)
	now := time.Now().Unix()

	expired, err := s.redisClient.ZRangeByScore(ctx, poolKey, &redis.ZRangeBy{
		Min: "-inf",
		Max: fmt.Sprintf("%d", now),
	}).Result()
	if err != nil {
		return err
	}

	for _, sandboxID := range expired {
		s.DeleteSandbox(ctx, apiKey, templateID, sandboxID)
	}

	return nil
}

func (s *Store) ClearPool(ctx context.Context, apiKey, templateID string) ([]string, error) {
	poolKey := s.getPoolKey(apiKey, templateID)
	statsKey := s.getStatsKey(apiKey, templateID)

	sandboxIDs, err := s.redisClient.ZRange(ctx, poolKey, 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get sandbox IDs from pool: %w", err)
	}

	if len(sandboxIDs) == 0 {
		return nil, nil
	}

	pipe := s.redisClient.Pipeline()

	for _, sandboxID := range sandboxIDs {
		pipe.ZRem(ctx, poolKey, sandboxID)
		ttlKey := s.getTTLKey(sandboxID)
		pipe.Del(ctx, ttlKey)
	}

	pipe.HSet(ctx, statsKey, "available", 0)

	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("failed to clear pool: %w", err)
	}

	zap.L().Info("cleared pool",
		zap.String("template_id", templateID),
		zap.Int("sandbox_count", len(sandboxIDs)),
	)
	return sandboxIDs, nil
}

func (s *Store) ClearAllPools(ctx context.Context, apiKey string, templateIDs []string) error {
	for _, templateID := range templateIDs {
		poolKey := s.getPoolKey(apiKey, templateID)
		statsKey := s.getStatsKey(apiKey, templateID)

		sandboxIDs, err := s.redisClient.ZRange(ctx, poolKey, 0, -1).Result()
		if err != nil {
			zap.L().Warn("failed to get sandbox IDs from pool",
				zap.String("template_id", templateID),
				zap.Error(err),
			)
			continue
		}

		if len(sandboxIDs) == 0 {
			continue
		}

		pipe := s.redisClient.Pipeline()

		for _, sandboxID := range sandboxIDs {
			pipe.ZRem(ctx, poolKey, sandboxID)
			ttlKey := s.getTTLKey(sandboxID)
			pipe.Del(ctx, ttlKey)
		}

		pipe.HSet(ctx, statsKey, "available", 0)

		if _, err := pipe.Exec(ctx); err != nil {
			zap.L().Warn("failed to clear pool",
				zap.String("template_id", templateID),
				zap.Error(err),
			)
			continue
		}

		zap.L().Info("cleared pool",
			zap.String("template_id", templateID),
			zap.Int("sandbox_count", len(sandboxIDs)),
		)
	}
	return nil
}

var (
	ErrPoolEmpty       = fmt.Errorf("pool is empty")
	ErrSandboxNotFound = fmt.Errorf("sandbox not found")
)
