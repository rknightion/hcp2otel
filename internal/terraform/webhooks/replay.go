package webhooks

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"sync"
	"time"
)

type replayVerdict int

const (
	verdictAllow replayVerdict = iota
	verdictDuplicate
	verdictStaleOrder
)

type replayEntry struct {
	key       string
	expiresAt time.Time
}

type entityOrderEntry struct {
	key        string
	latestTime time.Time
	expiresAt  time.Time
}

// replayGuard enforces strictly bounded replay suppression and out-of-order
// timestamp protection using fixed-cap LRU maps with TTL expiration.
type replayGuard struct {
	mu                 sync.Mutex
	maxReplayEntries   int
	replayTTL          time.Duration
	maxTrackedEntities int
	entityTTL          time.Duration

	seenList *list.List
	seenMap  map[string]*list.Element

	entityList *list.List
	entityMap  map[string]*list.Element
}

func newReplayGuard(maxReplay int, replayTTL time.Duration, maxEntities int, entityTTL time.Duration) *replayGuard {
	return &replayGuard{
		maxReplayEntries:   maxReplay,
		replayTTL:          replayTTL,
		maxTrackedEntities: maxEntities,
		entityTTL:          entityTTL,
		seenList:           list.New(),
		seenMap:            make(map[string]*list.Element),
		entityList:         list.New(),
		entityMap:          make(map[string]*list.Element),
	}
}

// CheckAndRecord tests whether a verified delivery is a replay or stale
// out-of-order event, recording fresh deliveries in bounded memory.
func (g *replayGuard) CheckAndRecord(now time.Time, fingerprint, entityKey string, sourceTime time.Time) replayVerdict {
	now = now.UTC()
	g.mu.Lock()
	defer g.mu.Unlock()

	g.pruneExpiredLocked(now)

	// 1. Exact/semantic duplicate delivery check.
	if el, ok := g.seenMap[fingerprint]; ok {
		entry := el.Value.(*replayEntry)
		if now.Before(entry.expiresAt) {
			g.seenList.MoveToFront(el)
			return verdictDuplicate
		}
		g.seenList.Remove(el)
		delete(g.seenMap, fingerprint)
	}

	// 2. Out-of-order timestamp check (strictly older timestamp for same entity).
	if entityKey != "" && !sourceTime.IsZero() {
		srcUTC := sourceTime.UTC()
		if el, ok := g.entityMap[entityKey]; ok {
			ent := el.Value.(*entityOrderEntry)
			if now.Before(ent.expiresAt) {
				if srcUTC.Before(ent.latestTime) {
					g.entityList.MoveToFront(el)
					return verdictStaleOrder
				}
				if srcUTC.After(ent.latestTime) {
					ent.latestTime = srcUTC
				}
				ent.expiresAt = now.Add(g.entityTTL)
				g.entityList.MoveToFront(el)
			} else {
				ent.latestTime = srcUTC
				ent.expiresAt = now.Add(g.entityTTL)
				g.entityList.MoveToFront(el)
			}
		} else {
			g.putEntityLocked(entityKey, srcUTC, now.Add(g.entityTTL))
		}
	}

	// 3. Record fresh delivery fingerprint.
	g.putReplayLocked(fingerprint, now.Add(g.replayTTL))
	return verdictAllow
}

func (g *replayGuard) stats() (replayEntries, trackedEntities int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.seenMap), len(g.entityMap)
}

func (g *replayGuard) putReplayLocked(key string, expiresAt time.Time) {
	if len(g.seenMap) >= g.maxReplayEntries {
		if back := g.seenList.Back(); back != nil {
			ev := back.Value.(*replayEntry)
			delete(g.seenMap, ev.key)
			g.seenList.Remove(back)
		}
	}
	el := g.seenList.PushFront(&replayEntry{key: key, expiresAt: expiresAt})
	g.seenMap[key] = el
}

func (g *replayGuard) putEntityLocked(key string, latestTime, expiresAt time.Time) {
	if len(g.entityMap) >= g.maxTrackedEntities {
		if back := g.entityList.Back(); back != nil {
			ev := back.Value.(*entityOrderEntry)
			delete(g.entityMap, ev.key)
			g.entityList.Remove(back)
		}
	}
	el := g.entityList.PushFront(&entityOrderEntry{
		key:        key,
		latestTime: latestTime,
		expiresAt:  expiresAt,
	})
	g.entityMap[key] = el
}

// pruneExpiredLocked lazily trims expired items from the tail of each LRU list
// in bounded O(k) steps per call so expired entries do not linger unnecessarily.
func (g *replayGuard) pruneExpiredLocked(now time.Time) {
	const maxPruneSteps = 16
	for range maxPruneSteps {
		back := g.seenList.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*replayEntry)
		if now.Before(ev.expiresAt) {
			break
		}
		delete(g.seenMap, ev.key)
		g.seenList.Remove(back)
	}
	for range maxPruneSteps {
		back := g.entityList.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*entityOrderEntry)
		if now.Before(ev.expiresAt) {
			break
		}
		delete(g.entityMap, ev.key)
		g.entityList.Remove(back)
	}
}

// deliveryFingerprint derives a fixed-length SHA-256 replay key from the
// source identifier and strictly allowlisted parsed metadata (never storing raw
// payload text in memory).
func deliveryFingerprint(sourceID string, parsed ParsedNotification, rawBody []byte) string {
	h := sha256.New()
	writePart := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}

	writePart(sourceID)
	writePart(parsed.RunID)
	writePart(parsed.WorkspaceID)
	writePart(parsed.AssessmentID)

	hasStructuredDetail := false
	if len(parsed.Notifications) > 0 {
		parts := make([]string, 0, len(parsed.Notifications))
		for _, n := range parsed.Notifications {
			ts := ""
			if !n.RunUpdatedAt.IsZero() {
				ts = n.RunUpdatedAt.UTC().Format(time.RFC3339Nano)
				hasStructuredDetail = true
			}
			if n.Trigger != "" || n.RunStatus != "" {
				hasStructuredDetail = true
			}
			parts = append(parts, n.Trigger+"|"+n.RunStatus+"|"+ts)
		}
		slices.Sort(parts)
		for _, p := range parts {
			writePart(p)
		}
	}
	if !hasStructuredDetail {
		bodySum := sha256.Sum256(rawBody)
		writePart(hex.EncodeToString(bodySum[:]))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func entityOrderKey(sourceID string, hint Hint) string {
	var b strings.Builder
	b.WriteString(sourceID)
	b.WriteByte('|')
	b.WriteString(string(hint.Kind))
	b.WriteByte('|')
	switch hint.Kind {
	case HintKindRun:
		b.WriteString(hint.RunID)
	case HintKindWorkspace, HintKindAssessment:
		b.WriteString(hint.WorkspaceID)
	default:
		return ""
	}
	return b.String()
}
