package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"entgo.io/ent/dialect/sql"
	"github.com/shopspring/decimal"
	"golang.org/x/sync/singleflight"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/usagelog"
	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xtime"
)

type QuotaWindow struct {
	Start        *time.Time
	End          *time.Time
	EndInclusive bool
}

type QuotaUsage struct {
	RequestCount int64
	TotalTokens  int64
	TotalCost    decimal.Decimal
}

type QuotaCheckResult struct {
	Allowed bool
	Message string
	Window  QuotaWindow
}

type QuotaResult struct {
	Window QuotaWindow
	Usage  QuotaUsage
}

// quotaCheckCacheTTL keeps the per-key runtime quota decision local. Quota is
// a node-local admission control: a hot request must not query usage_logs in
// a remote database. Expired decisions are served stale and refreshed in the
// background; local usage writes remain visible on the next TTL cycle.
const quotaCheckCacheTTL = 5 * time.Minute

type quotaCheckCacheEntry struct {
	result  QuotaCheckResult
	expires time.Time
	dirty   bool
}

type QuotaService struct {
	ent    *ent.Client
	system *SystemService

	quotaCacheMu    sync.RWMutex
	quotaCache      map[string]quotaCheckCacheEntry
	quotaSeen       map[int]struct{}
	quotaDirty      map[int]struct{}
	quotaGeneration map[int]uint64
	quotaRefresh    singleflight.Group
}

func NewQuotaService(entClient *ent.Client, systemService *SystemService) *QuotaService {
	svc := &QuotaService{
		ent:             entClient,
		system:          systemService,
		quotaCache:      make(map[string]quotaCheckCacheEntry),
		quotaSeen:       make(map[int]struct{}),
		quotaDirty:      make(map[int]struct{}),
		quotaGeneration: make(map[int]uint64),
	}
	svc.installUsageHook()
	return svc
}

// installUsageHook marks a key's cached quota decisions stale after its usage
// rows are committed, so local usage writes are visible on the next check
// instead of waiting for the cache TTL.
func (s *QuotaService) installUsageHook() {
	if s.ent == nil {
		return
	}
	s.ent.UsageLog.Use(func(next ent.Mutator) ent.Mutator {
		return ent.MutateFunc(func(ctx context.Context, mutation ent.Mutation) (ent.Value, error) {
			m, ok := mutation.(*ent.UsageLogMutation)
			if !ok {
				return next.Mutate(ctx, mutation)
			}
			ids := make(map[int]struct{}, 2)
			if id, ok := m.APIKeyID(); ok && id != 0 {
				ids[id] = struct{}{}
			}
			if !m.Op().Is(ent.OpCreate) {
				if mutationIDs, err := m.IDs(ctx); err == nil && len(mutationIDs) > 0 {
					client := m.Client()
					oldIDs, err := authz.RunAsHost(ctx, client, "quota-usage-hook", func(hostCtx context.Context) ([]int, error) {
						return client.UsageLog.Query().Where(usagelog.IDIn(mutationIDs...)).Select(usagelog.FieldAPIKeyID).Ints(hostCtx)
					})
					if err == nil {
						for _, id := range oldIDs {
							ids[id] = struct{}{}
						}
					}
				}
			}
			value, err := next.Mutate(ctx, mutation)
			if err != nil {
				return value, err
			}
			if id, ok := m.APIKeyID(); ok && id != 0 {
				ids[id] = struct{}{}
			}
			if len(ids) == 0 {
				return value, nil
			}
			idList := make([]int, 0, len(ids))
			for id := range ids {
				idList = append(idList, id)
			}
			if tx, txErr := m.Tx(); txErr == nil {
				ctx = ent.NewTxContext(ctx, tx)
			}
			runAfterCommit(ctx, func(context.Context) { s.markQuotaDirty(idList...) })
			return value, nil
		})
	})
}

func (s *QuotaService) CheckAPIKeyQuota(ctx context.Context, apiKeyID int, quota *objects.APIKeyQuota) (QuotaCheckResult, error) {
	if quota == nil {
		return QuotaCheckResult{Allowed: true}, nil
	}

	cacheKey := s.quotaCheckCacheKey(ctx, apiKeyID, quota)

	// Mark the key as admitted once so committed usage updates invalidate later
	// decisions, while a truly cold key still fails open once while warming.
	s.quotaCacheMu.Lock()
	if s.quotaSeen == nil {
		s.quotaSeen = make(map[int]struct{})
	}
	s.quotaSeen[apiKeyID] = struct{}{}
	s.quotaCacheMu.Unlock()

	s.quotaCacheMu.RLock()
	entry, ok := s.quotaCache[cacheKey]
	_, dirtyID := s.quotaDirty[apiKeyID]
	generation := s.quotaGeneration[apiKeyID]
	s.quotaCacheMu.RUnlock()

	if dirtyID || (ok && entry.dirty) {
		// A local usage write landed since this decision was cached. Recompute
		// synchronously so a quota cannot stay over-admitted for the whole TTL.
		result, err := s.checkAPIKeyQuota(ctx, apiKeyID, quota)
		if err != nil {
			return QuotaCheckResult{}, err
		}
		if s.storeQuotaCheckResultIfGeneration(apiKeyID, cacheKey, result, generation) {
			s.clearQuotaDirtyIfGeneration(apiKeyID, generation)
		}
		return result, nil
	}

	if ok {
		if time.Now().After(entry.expires) {
			s.refreshQuotaCheckAsync(ctx, apiKeyID, quota, cacheKey, generation)
		}

		return entry.result, nil
	}

	// Cold miss: admission is node-local and the request path must never block
	// on usage_logs/requests aggregates. Fail open for this request while the
	// exact decision is computed in the background and cached.
	loc := time.UTC
	if s.system != nil {
		loc = s.system.TimeLocation(ctx)
	}
	window, err := quotaWindow(xtime.UTCNow(), quota.Period, loc)
	if err != nil {
		return QuotaCheckResult{}, err
	}
	s.refreshQuotaCheckAsync(ctx, apiKeyID, quota, cacheKey, generation)

	return QuotaCheckResult{Allowed: true, Window: window}, nil
}

func (s *QuotaService) quotaCheckCacheKey(ctx context.Context, apiKeyID int, quota *objects.APIKeyQuota) string {
	encoded, err := json.Marshal(quota)
	if err != nil {
		encoded = []byte(fmt.Sprintf("%+v", quota))
	}

	loc := time.UTC
	if s.system != nil {
		loc = s.system.TimeLocation(ctx)
	}

	return fmt.Sprintf("%d:%s:%s", apiKeyID, encoded, loc.String())
}

func (s *QuotaService) storeQuotaCheckResult(cacheKey string, result QuotaCheckResult) {
	s.quotaCacheMu.Lock()
	if s.quotaCache == nil {
		s.quotaCache = make(map[string]quotaCheckCacheEntry)
	}
	s.quotaCache[cacheKey] = quotaCheckCacheEntry{result: result, expires: time.Now().Add(quotaCheckCacheTTL)}
	s.quotaCacheMu.Unlock()
}

func (s *QuotaService) storeQuotaCheckResultIfGeneration(apiKeyID int, cacheKey string, result QuotaCheckResult, generation uint64) bool {
	s.quotaCacheMu.Lock()
	defer s.quotaCacheMu.Unlock()
	if s.quotaGeneration[apiKeyID] != generation {
		return false
	}
	if s.quotaCache == nil {
		s.quotaCache = make(map[string]quotaCheckCacheEntry)
	}
	s.quotaCache[cacheKey] = quotaCheckCacheEntry{result: result, expires: time.Now().Add(quotaCheckCacheTTL)}
	return true
}

func (s *QuotaService) markQuotaDirty(ids ...int) {
	s.quotaCacheMu.Lock()
	defer s.quotaCacheMu.Unlock()
	if s.quotaDirty == nil {
		s.quotaDirty = make(map[int]struct{})
	}
	if s.quotaGeneration == nil {
		s.quotaGeneration = make(map[int]uint64)
	}
	for _, id := range ids {
		if id == 0 {
			continue
		}
		if _, seen := s.quotaSeen[id]; !seen {
			continue
		}
		s.quotaDirty[id] = struct{}{}
		s.quotaGeneration[id]++
		prefix := fmt.Sprintf("%d:", id)
		for cacheKey, entry := range s.quotaCache {
			if strings.HasPrefix(cacheKey, prefix) {
				entry.dirty = true
				s.quotaCache[cacheKey] = entry
				s.quotaRefresh.Forget(cacheKey)
			}
		}
	}
}

func (s *QuotaService) clearQuotaDirtyIfGeneration(apiKeyID int, generation uint64) {
	s.quotaCacheMu.Lock()
	if s.quotaGeneration[apiKeyID] == generation {
		delete(s.quotaDirty, apiKeyID)
	}
	s.quotaCacheMu.Unlock()
}

func (s *QuotaService) refreshQuotaCheckAsync(ctx context.Context, apiKeyID int, quota *objects.APIKeyQuota, cacheKey string, generation uint64) {
	s.quotaRefresh.DoChan(cacheKey, func() (any, error) {
		refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()

		result, err := s.checkAPIKeyQuota(refreshCtx, apiKeyID, quota)
		if err != nil {
			log.Warn(refreshCtx, "quota check background refresh failed",
				log.Int("api_key_id", apiKeyID), log.Cause(err))

			return nil, nil
		}

		s.storeQuotaCheckResultIfGeneration(apiKeyID, cacheKey, result, generation)

		return nil, nil
	})
}

func (s *QuotaService) checkAPIKeyQuota(ctx context.Context, apiKeyID int, quota *objects.APIKeyQuota) (QuotaCheckResult, error) {
	if quota == nil {
		return QuotaCheckResult{Allowed: true}, nil
	}

	loc := s.system.TimeLocation(ctx)

	window, err := quotaWindow(xtime.UTCNow(), quota.Period, loc)
	if err != nil {
		return QuotaCheckResult{}, err
	}

	if quota.Requests != nil {
		reqCount, err := authz.RunWithSystemBypass(ctx, "quota-request-count", func(bypassCtx context.Context) (int64, error) {
			return s.requestCount(bypassCtx, apiKeyID, window)
		})
		if err != nil {
			return QuotaCheckResult{}, err
		}

		if reqCount >= *quota.Requests {
			return QuotaCheckResult{
				Allowed: false,
				Message: fmt.Sprintf("requests quota exceeded: %d/%d", reqCount, *quota.Requests),
				Window:  window,
			}, nil
		}
	}

	if quota.TotalTokens == nil && quota.Cost == nil {
		return QuotaCheckResult{
			Allowed: true,
			Window:  window,
		}, nil
	}

	usageAgg, err := authz.RunWithSystemBypass(ctx, "quota-usage-agg", func(bypassCtx context.Context) (usageAggResult, error) {
		return s.usageAgg(bypassCtx, apiKeyID, window, quota.TotalTokens != nil, quota.Cost != nil)
	})
	if err != nil {
		return QuotaCheckResult{}, err
	}

	if quota.TotalTokens != nil && usageAgg.TotalTokens >= *quota.TotalTokens {
		return QuotaCheckResult{
			Allowed: false,
			Message: fmt.Sprintf("total_tokens quota exceeded: %d/%d", usageAgg.TotalTokens, *quota.TotalTokens),
			Window:  window,
		}, nil
	}

	if quota.Cost != nil && usageAgg.TotalCost.GreaterThanOrEqual(*quota.Cost) {
		return QuotaCheckResult{
			Allowed: false,
			Message: fmt.Sprintf("cost quota exceeded: %s/%s", usageAgg.TotalCost.String(), quota.Cost.String()),
			Window:  window,
		}, nil
	}

	return QuotaCheckResult{
		Allowed: true,
		Window:  window,
	}, nil
}

// ProfileQuotaUsage is the per-profile quota usage of an API key, shared by the
// admin and OpenAPI GraphQL resolvers so the "iterate profiles → GetQuota" logic
// lives in one place.
type ProfileQuotaUsage struct {
	ProfileName string
	Quota       *objects.APIKeyQuota
	Window      QuotaWindow
	Usage       QuotaUsage
}

// ProfileQuotaUsages returns the realtime quota usage for every profile on the
// given API key that has a quota configured. The caller is responsible for
// loading the key (and thereby applying authorization); this method only reads
// usage aggregates for the key's id.
func (s *QuotaService) ProfileQuotaUsages(ctx context.Context, apiKey *ent.APIKey) ([]ProfileQuotaUsage, error) {
	if apiKey.Profiles == nil || len(apiKey.Profiles.Profiles) == 0 {
		return nil, nil
	}

	out := make([]ProfileQuotaUsage, 0, len(apiKey.Profiles.Profiles))

	for _, p := range apiKey.Profiles.Profiles {
		if p.Quota == nil {
			continue
		}

		res, err := s.GetQuota(ctx, apiKey.ID, p.Quota)
		if err != nil {
			return nil, err
		}

		out = append(out, ProfileQuotaUsage{
			ProfileName: p.Name,
			Quota:       p.Quota,
			Window:      res.Window,
			Usage:       res.Usage,
		})
	}

	return out, nil
}

func (s *QuotaService) GetQuota(ctx context.Context, apiKeyID int, quota *objects.APIKeyQuota) (QuotaResult, error) {
	if quota == nil {
		return QuotaResult{}, nil
	}

	loc := s.system.TimeLocation(ctx)

	window, err := quotaWindow(xtime.UTCNow(), quota.Period, loc)
	if err != nil {
		return QuotaResult{}, err
	}

	// The caller authorized access to the key; the usage aggregates are host reads.
	reqCount, err := authz.RunAsHost(ctx, s.ent, "quota-request-count", func(hostCtx context.Context) (int64, error) {
		return s.requestCount(hostCtx, apiKeyID, window)
	})
	if err != nil {
		return QuotaResult{}, err
	}

	usageAgg, err := authz.RunAsHost(ctx, s.ent, "quota-usage-agg", func(hostCtx context.Context) (usageAggResult, error) {
		return s.usageAgg(hostCtx, apiKeyID, window, true, true)
	})
	if err != nil {
		return QuotaResult{}, err
	}

	return QuotaResult{
		Window: window,
		Usage: QuotaUsage{
			RequestCount: reqCount,
			TotalTokens:  usageAgg.TotalTokens,
			TotalCost:    usageAgg.TotalCost,
		},
	}, nil
}

func quotaWindow(now time.Time, period objects.APIKeyQuotaPeriod, loc *time.Location) (QuotaWindow, error) {
	if loc == nil {
		loc = time.UTC
	}

	switch period.Type {
	case objects.APIKeyQuotaPeriodTypeAllTime:
		end := now
		return QuotaWindow{End: &end, EndInclusive: true}, nil
	case objects.APIKeyQuotaPeriodTypePastDuration:
		if period.PastDuration == nil {
			return QuotaWindow{}, fmt.Errorf("pastDuration is required")
		}

		if period.PastDuration.Value <= 0 {
			return QuotaWindow{}, fmt.Errorf("pastDuration.value must be positive")
		}

		var d time.Duration

		switch period.PastDuration.Unit {
		case objects.APIKeyQuotaPastDurationUnitMinute:
			d = time.Duration(period.PastDuration.Value) * time.Minute
		case objects.APIKeyQuotaPastDurationUnitHour:
			d = time.Duration(period.PastDuration.Value) * time.Hour
		case objects.APIKeyQuotaPastDurationUnitDay:
			d = time.Duration(period.PastDuration.Value) * 24 * time.Hour
		default:
			return QuotaWindow{}, fmt.Errorf("unknown pastDuration.unit: %s", period.PastDuration.Unit)
		}

		start := now.Add(-d)
		end := now

		return QuotaWindow{Start: &start, End: &end, EndInclusive: true}, nil
	case objects.APIKeyQuotaPeriodTypeCalendarDuration:
		if period.CalendarDuration == nil {
			return QuotaWindow{}, fmt.Errorf("calendarDuration is required")
		}

		switch period.CalendarDuration.Unit {
		case objects.APIKeyQuotaCalendarDurationUnitDay:
			nowLocal := now.In(loc)
			startLocal := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), 0, 0, 0, 0, loc)
			endLocal := startLocal.AddDate(0, 0, 1)
			start := startLocal.UTC()
			end := endLocal.UTC()

			return QuotaWindow{Start: &start, End: &end}, nil
		case objects.APIKeyQuotaCalendarDurationUnitMonth:
			nowLocal := now.In(loc)
			startLocal := time.Date(nowLocal.Year(), nowLocal.Month(), 1, 0, 0, 0, 0, loc)
			endLocal := startLocal.AddDate(0, 1, 0)
			start := startLocal.UTC()
			end := endLocal.UTC()

			return QuotaWindow{Start: &start, End: &end}, nil
		default:
			return QuotaWindow{}, fmt.Errorf("unknown calendarDuration.unit: %s", period.CalendarDuration.Unit)
		}
	default:
		return QuotaWindow{}, fmt.Errorf("unknown period.type: %s", period.Type)
	}
}

func (s *QuotaService) requestCount(ctx context.Context, apiKeyID int, window QuotaWindow) (int64, error) {
	q := s.ent.UsageLog.Query().Where(usagelog.APIKeyIDEQ(apiKeyID))

	if window.Start != nil {
		q = q.Where(usagelog.CreatedAtGTE(*window.Start))
	}

	if window.End != nil {
		if window.EndInclusive {
			q = q.Where(usagelog.CreatedAtLTE(*window.End))
		} else {
			q = q.Where(usagelog.CreatedAtLT(*window.End))
		}
	}

	n, err := q.Count(ctx)
	if err != nil {
		return 0, err
	}

	return int64(n), nil
}

type usageAggResult struct {
	TotalTokens int64
	TotalCost   decimal.Decimal
}

func (s *QuotaService) usageAgg(ctx context.Context, apiKeyID int, window QuotaWindow, needTokens bool, needCost bool) (usageAggResult, error) {
	if !needTokens && !needCost {
		return usageAggResult{}, nil
	}

	queryAgg := func(q *ent.UsageLogQuery) (usageAggResult, error) {
		if window.Start != nil {
			q = q.Where(usagelog.CreatedAtGTE(*window.Start))
		}

		if window.End != nil {
			if window.EndInclusive {
				q = q.Where(usagelog.CreatedAtLTE(*window.End))
			} else {
				q = q.Where(usagelog.CreatedAtLT(*window.End))
			}
		}

		switch {
		case needTokens && needCost:
			type row struct {
				TotalTokens int64   `json:"total_tokens"`
				TotalCost   float64 `json:"total_cost"`
			}

			var rows []row

			err := q.Modify(func(s *sql.Selector) {
				s.Select(
					sql.As(fmt.Sprintf("COALESCE(SUM(%s), 0)", s.C(usagelog.FieldTotalTokens)), "total_tokens"),
					sql.As(fmt.Sprintf("COALESCE(SUM(%s), 0)", s.C(usagelog.FieldTotalCost)), "total_cost"),
				)
			}).Scan(ctx, &rows)
			if err != nil {
				return usageAggResult{}, err
			}

			if len(rows) == 0 {
				return usageAggResult{TotalCost: decimal.Zero}, nil
			}

			return usageAggResult{
				TotalTokens: rows[0].TotalTokens,
				TotalCost:   decimal.NewFromFloat(rows[0].TotalCost),
			}, nil
		case needTokens:
			type row struct {
				TotalTokens int64 `json:"total_tokens"`
			}

			var rows []row

			err := q.Modify(func(s *sql.Selector) {
				s.Select(
					sql.As(fmt.Sprintf("COALESCE(SUM(%s), 0)", s.C(usagelog.FieldTotalTokens)), "total_tokens"),
				)
			}).Scan(ctx, &rows)
			if err != nil {
				return usageAggResult{}, err
			}

			if len(rows) == 0 {
				return usageAggResult{TotalCost: decimal.Zero}, nil
			}

			return usageAggResult{TotalTokens: rows[0].TotalTokens, TotalCost: decimal.Zero}, nil
		default:
			type row struct {
				TotalCost float64 `json:"total_cost"`
			}

			var rows []row

			err := q.Modify(func(s *sql.Selector) {
				s.Select(
					sql.As(fmt.Sprintf("COALESCE(SUM(%s), 0)", s.C(usagelog.FieldTotalCost)), "total_cost"),
				)
			}).Scan(ctx, &rows)
			if err != nil {
				return usageAggResult{}, err
			}

			if len(rows) == 0 {
				return usageAggResult{TotalCost: decimal.Zero}, nil
			}

			return usageAggResult{TotalCost: decimal.NewFromFloat(rows[0].TotalCost)}, nil
		}
	}

	agg1, err := queryAgg(s.ent.UsageLog.Query().Where(usagelog.APIKeyIDEQ(apiKeyID)))
	if err != nil {
		return usageAggResult{}, err
	}

	//  Compatible with old usage log without api_key_id.
	//  DO NOT NEED FOR NOW.
	// agg2, err := queryAgg(s.ent.UsageLog.Query().Where(
	// 	usagelog.APIKeyIDIsNil(),
	// 	usagelog.HasRequestWith(request.APIKeyIDEQ(apiKeyID)),
	// ))
	// if err != nil {
	// 	return usageAggResult{}, err
	// }

	return usageAggResult{
		TotalTokens: agg1.TotalTokens, // + agg2.TotalTokens,
		TotalCost:   agg1.TotalCost,   // .Add(agg2.TotalCost),
	}, nil
}
