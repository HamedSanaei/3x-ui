package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/mhsanaei/3x-ui/v3/internal/database"
	"github.com/mhsanaei/3x-ui/v3/internal/database/inboundmove"
	"github.com/mhsanaei/3x-ui/v3/internal/database/model"
	"github.com/mhsanaei/3x-ui/v3/internal/logger"
	"github.com/mhsanaei/3x-ui/v3/internal/web/runtime"
)

const nodeDeleteFallbackPrefix = "v1:"

var (
	// Test-only hooks for deterministic concurrency regression coverage.
	testHookAfterCaptureInboundsRead func()
	testHookAfterDeleteProvenCapture func()
)

type nodeDeleteIdentityKey struct {
	nodeID int
	email  string
}

type nodeDeleteInboundWitness struct {
	inboundID        int
	nodeID           int
	incarnation      string
	snapshotRevision string
	deliveredFP      string
}

// nodeDeleteProvenIdentity binds a pre-detach exact-confirmed fallback identity
// to the coherent snapshot witnesses observed before detachment.
type nodeDeleteProvenIdentity struct {
	dbGeneration       uint64
	clientID           int
	canonicalTS        int64
	canonicalSub       string
	node               model.Node
	identity           string
	witnesses          []nodeDeleteInboundWitness
	capturedInboundIDs map[int]struct{}
	requireAll         bool
}

type nodeDeleteCommittedState struct {
	generation       string
	primaryIdentity  string
	detachedInbounds map[int]struct{}
}

// nodeDeleteProvenPlan carries coherent pre-detach proofs for one delete request
// and tracks this request's own committed detaches across sibling inbounds.
type nodeDeleteProvenPlan struct {
	mu        sync.Mutex
	entries   map[nodeDeleteIdentityKey]nodeDeleteProvenIdentity
	committed map[nodeDeleteIdentityKey]*nodeDeleteCommittedState
}

type nodeDeleteVerifiedFallback struct {
	node     model.Node
	identity string
}

type nodeDeleteVerifiedMap map[string]nodeDeleteVerifiedFallback

type provenSettingsEntry struct {
	Email     string `json:"email"`
	SubID     string `json:"subId"`
	CreatedAt int64  `json:"created_at"`
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// nodeDeleteFallbackScopeHash binds a queued fallback digest to its exact ticket
// generation, primary identity, and proven node enrollment without storing credentials.
func nodeDeleteFallbackScopeHash(node *model.Node, generation, primaryIdentity string) string {
	if node == nil || node.Id <= 0 || node.Guid == "" || generation == "" || primaryIdentity == "" {
		return ""
	}
	fields := []string{
		"node-delete-fallback-v1",
		strconv.Itoa(node.Id),
		strconv.FormatInt(node.CreatedAt, 10),
		node.Guid,
		node.Scheme,
		node.Address,
		strconv.Itoa(node.Port),
		node.BasePath,
		node.ApiToken,
		strconv.FormatBool(node.AllowPrivateAddress),
		node.TlsVerifyMode,
		node.PinnedCertSha256,
		node.OutboundTag,
		generation,
		primaryIdentity,
	}
	data, _ := json.Marshal(fields)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func formatScopedDeleteFallback(fallbackIdentity string, node *model.Node, generation, primaryIdentity string) string {
	if !isLowerHex64(fallbackIdentity) || fallbackIdentity == primaryIdentity {
		return ""
	}
	scope := nodeDeleteFallbackScopeHash(node, generation, primaryIdentity)
	if scope == "" {
		return ""
	}
	return nodeDeleteFallbackPrefix + fallbackIdentity + ":" + scope
}

func parseScopedDeleteFallback(encoded string) (fallbackIdentity, scope string, ok bool) {
	rest, found := strings.CutPrefix(encoded, nodeDeleteFallbackPrefix)
	if !found {
		return "", "", false
	}
	fb, sc, sep := strings.Cut(rest, ":")
	if !sep || !isLowerHex64(fb) || !isLowerHex64(sc) {
		return "", "", false
	}
	return fb, sc, true
}

func clearNodePendingDeleteFallbacksTx(tx *gorm.DB, nodeID int) error {
	if nodeID <= 0 {
		return nil
	}
	return tx.Exec(
		"UPDATE node_pending_client_deletes SET fallback_identity = '' WHERE node_id = ? AND fallback_identity <> ''",
		nodeID,
	).Error
}

func loadNodeEnrollmentRow(tx *gorm.DB, nodeID int) (model.Node, error) {
	var node model.Node
	err := tx.Select("id", "created_at", "enable", "guid", "scheme", "address", "port",
		"base_path", "api_token", "allow_private_address", "tls_verify_mode", "pinned_cert_sha256", "outbound_tag").
		Where("id = ?", nodeID).Take(&node).Error
	if err != nil {
		return model.Node{}, err
	}
	decryptToken(&node)
	return node, nil
}

// extractSettingsEntriesFromRaw scans only the requested emails from raw JSON
// without allocating a full settings index across non-target clients.
func extractSettingsEntriesFromRaw(raw string, wanted map[string]struct{}) (map[string][]provenSettingsEntry, bool) {
	if len(wanted) == 0 || raw == "" {
		return nil, true
	}
	b := []byte(raw)
	n := len(b)
	i := skipJSONSpaces(b, 0)
	if i >= n || b[i] != '{' {
		return nil, false
	}
	i = skipJSONSpaces(b, i+1)
	if i < n && b[i] == '}' {
		return nil, true
	}
	out := make(map[string][]provenSettingsEntry, len(wanted))
	for {
		i = skipJSONSpaces(b, i)
		if i >= n || b[i] != '"' {
			return nil, false
		}
		kEnd, ok := skipJSONString(b, i)
		if !ok {
			return nil, false
		}
		isClients := bytes.Equal(b[i+1:kEnd-1], []byte("clients"))
		if !isClients && bytes.IndexByte(b[i+1:kEnd-1], '\\') >= 0 {
			if key, _, kOK := scanJSONString(b, i); kOK {
				isClients = key == "clients"
			}
		}
		i = skipJSONSpaces(b, kEnd)
		if i >= n || b[i] != ':' {
			return nil, false
		}
		i = skipJSONSpaces(b, i+1)
		if i >= n {
			return nil, false
		}
		if isClients && b[i] == '[' {
			i = skipJSONSpaces(b, i+1)
			if i < n && b[i] == ']' {
				return out, true
			}
			for {
				i = skipJSONSpaces(b, i)
				if i >= n || b[i] != '{' {
					return nil, false
				}
				objStart := i
				objEnd, matched, scanOK := scanTargetClientObject(b, objStart, wanted)
				if !scanOK {
					return nil, false
				}
				if matched {
					var entry provenSettingsEntry
					if err := json.Unmarshal(b[objStart:objEnd], &entry); err != nil {
						return nil, false
					}
					if _, want := wanted[entry.Email]; want {
						out[entry.Email] = append(out[entry.Email], entry)
					}
				}
				i = skipJSONSpaces(b, objEnd)
				if i < n && b[i] == ',' {
					i++
					continue
				}
				if i < n && b[i] == ']' {
					return out, true
				}
				return nil, false
			}
		}
		nextI, ok := skipJSONValue(b, i)
		if !ok {
			return nil, false
		}
		i = skipJSONSpaces(b, nextI)
		if i < n && b[i] == ',' {
			i++
			continue
		}
		if i < n && b[i] == '}' {
			return out, true
		}
		return nil, false
	}
}

func scanTargetClientObject(b []byte, start int, wanted map[string]struct{}) (end int, matched bool, ok bool) {
	n := len(b)
	i := skipJSONSpaces(b, start+1)
	if i < n && b[i] == '}' {
		return i + 1, false, true
	}
	for {
		i = skipJSONSpaces(b, i)
		if i >= n || b[i] != '"' {
			return 0, false, false
		}
		kEnd, kOK := skipJSONString(b, i)
		if !kOK {
			return 0, false, false
		}
		isEmail := bytes.Equal(b[i+1:kEnd-1], []byte("email"))
		if !isEmail && bytes.IndexByte(b[i+1:kEnd-1], '\\') >= 0 {
			if key, _, sOK := scanJSONString(b, i); sOK {
				isEmail = key == "email"
			}
		}
		i = skipJSONSpaces(b, kEnd)
		if i >= n || b[i] != ':' {
			return 0, false, false
		}
		i = skipJSONSpaces(b, i+1)
		if i >= n {
			return 0, false, false
		}
		if isEmail && b[i] == '"' {
			vEnd, vOK := skipJSONString(b, i)
			if !vOK {
				return 0, false, false
			}
			inner := b[i+1 : vEnd-1]
			if bytes.IndexByte(inner, '\\') < 0 {
				if _, want := wanted[string(inner)]; want {
					matched = true
				}
			} else if val, _, sOK := scanJSONString(b, i); sOK {
				if _, want := wanted[val]; want {
					matched = true
				}
			}
			i = vEnd
		} else {
			nextI, vOK := skipJSONValue(b, i)
			if !vOK {
				return 0, false, false
			}
			i = nextI
		}
		i = skipJSONSpaces(b, i)
		if i < n && b[i] == ',' {
			i++
			continue
		}
		if i < n && b[i] == '}' {
			return i + 1, matched, true
		}
		return 0, false, false
	}
}

func extractSettingsEntriesFromIdx(idx *fastSettingsIndex, emails []string) (map[string][]provenSettingsEntry, bool) {
	out := make(map[string][]provenSettingsEntry, len(emails))
	for _, email := range emails {
		for _, pos := range idx.findExactPositions(email) {
			sp := idx.spans[pos]
			var entry provenSettingsEntry
			if err := json.Unmarshal([]byte(idx.raw[sp.start:sp.end]), &entry); err != nil {
				return nil, false
			}
			if entry.Email == email {
				out[email] = append(out[email], entry)
			}
		}
	}
	return out, true
}

func extractSettingsEntriesForInbound(raw string, idx *fastSettingsIndex, emails []string) (map[string][]provenSettingsEntry, bool) {
	if len(emails) == 0 {
		return nil, true
	}
	if idx != nil && (raw == "" || idx.raw == raw) {
		return extractSettingsEntriesFromIdx(idx, emails)
	}
	if raw == "" {
		return nil, true
	}
	wanted := make(map[string]struct{}, len(emails))
	for _, email := range emails {
		wanted[email] = struct{}{}
	}
	if out, ok := extractSettingsEntriesFromRaw(raw, wanted); ok {
		return out, true
	}
	var doc struct {
		Clients []provenSettingsEntry `json:"clients"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return nil, false
	}
	out := make(map[string][]provenSettingsEntry, len(emails))
	for _, entry := range doc.Clients {
		if _, want := wanted[entry.Email]; want {
			out[entry.Email] = append(out[entry.Email], entry)
		}
	}
	return out, true
}

// captureNodeDeleteProvenIdentities derives exact-confirmed per-node fallback proofs
// inside one coherent read snapshot off the serialized writer.
func captureNodeDeleteProvenIdentities(db *gorm.DB, inboundSvc *InboundService, records map[string]*model.ClientRecord, inboundIDs []int) (*nodeDeleteProvenPlan, error) {
	if len(records) == 0 || len(inboundIDs) == 0 {
		return nil, nil
	}
	if inboundSvc == nil {
		inboundSvc = &InboundService{}
	}
	reqByID := make(map[int]*model.ClientRecord, len(records))
	clientIDs := make([]int, 0, len(records))
	for _, rec := range records {
		if rec == nil || rec.Id <= 0 || rec.Email == "" || rec.CreatedAt <= 0 {
			continue
		}
		if _, seen := reqByID[rec.Id]; !seen {
			reqByID[rec.Id] = rec
			clientIDs = append(clientIDs, rec.Id)
		}
	}
	if len(clientIDs) == 0 {
		return nil, nil
	}
	slices.Sort(clientIDs)

	dbGen := database.ConnectionGeneration()
	rootDB := database.GetDB()
	var plan *nodeDeleteProvenPlan

	err := readNodeSnapshot(db, func(snapTx *gorm.DB) error {
		ctx := snapTx.Statement.Context
		if ctx == nil {
			ctx = context.Background()
		}

		// Re-read canonical client rows inside the snapshot for full coherence.
		snapByID := make(map[int]*model.ClientRecord, len(clientIDs))
		snapByEmail := make(map[string]*model.ClientRecord, len(clientIDs))
		snapClientIDs := make([]int, 0, len(clientIDs))
		for _, batch := range chunkInts(clientIDs, sqlInChunk) {
			var rows []model.ClientRecord
			if err := snapTx.Select("id", "email", "created_at", "sub_id").Where("id IN ?", batch).Find(&rows).Error; err != nil {
				return err
			}
			for i := range rows {
				r := &rows[i]
				req := reqByID[r.Id]
				if req == nil || r.Email != req.Email || r.CreatedAt != req.CreatedAt || r.SubID != req.SubID || r.CreatedAt <= 0 {
					continue
				}
				snapByID[r.Id] = r
				snapByEmail[r.Email] = r
				snapClientIDs = append(snapClientIDs, r.Id)
			}
		}
		if len(snapClientIDs) == 0 {
			return nil
		}
		slices.Sort(snapClientIDs)

		var remoteNodeIDs []int
		for _, batch := range chunkInts(uniqueInts(inboundIDs), sqlInChunk) {
			var ids []int
			if err := snapTx.Model(&model.Inbound{}).
				Where("id IN ? AND node_id IS NOT NULL", batch).
				Distinct().Pluck("node_id", &ids).Error; err != nil {
				return err
			}
			remoteNodeIDs = append(remoteNodeIDs, ids...)
		}
		remoteNodeIDs = uniqueInts(remoteNodeIDs)
		if len(remoteNodeIDs) == 0 {
			return nil
		}
		slices.Sort(remoteNodeIDs)

		type slimLink struct {
			ClientID         int
			InboundID        int
			Incarnation      string
			NodeID           int
			NodeDeliveredFp  string
			SnapshotRevision string
		}
		var links []slimLink
		for _, batch := range chunkInts(snapClientIDs, sqlInChunk) {
			var rows []slimLink
			if err := snapTx.Table("client_inbounds").
				Select("client_inbounds.client_id, client_inbounds.inbound_id, client_inbounds.incarnation, inbounds.node_id, inbounds.node_delivered_fp, inbounds.snapshot_revision").
				Joins("JOIN inbounds ON inbounds.id = client_inbounds.inbound_id").
				Where("client_inbounds.client_id IN ? AND inbounds.node_id IN ?", batch, remoteNodeIDs).
				Scan(&rows).Error; err != nil {
				return err
			}
			links = append(links, rows...)
		}
		if len(links) == 0 {
			return nil
		}

		// Collect candidate inbounds carrying a confirmed baseline without reading settings yet.
		emailsByInbound := make(map[int][]string)
		inboundNode := make(map[int]int)
		var candidateInboundIDs []int
		for _, link := range links {
			rec := snapByID[link.ClientID]
			if rec == nil || link.NodeDeliveredFp == "" || link.Incarnation == "" {
				continue
			}
			if _, seen := inboundNode[link.InboundID]; !seen {
				inboundNode[link.InboundID] = link.NodeID
				candidateInboundIDs = append(candidateInboundIDs, link.InboundID)
			}
			emailsByInbound[link.InboundID] = append(emailsByInbound[link.InboundID], rec.Email)
		}
		if len(candidateInboundIDs) == 0 {
			return nil
		}
		slices.Sort(candidateInboundIDs)

		// Reuse cached fastSettingsIndex to avoid reading Settings bytes on ordinary deletes.
		cachedIdx := make(map[int]*fastSettingsIndex, len(candidateInboundIDs))
		var uncachedIDs []int
		for _, ibID := range candidateInboundIDs {
			if idx := inboundSettingsIdxCache.getOne(rootDB, ibID); idx != nil {
				cachedIdx[ibID] = idx
			} else {
				uncachedIDs = append(uncachedIDs, ibID)
			}
		}
		rawSettingsByID := make(map[int]string, len(uncachedIDs))
		for _, batch := range chunkInts(uncachedIDs, sqlInChunk) {
			var rows []struct {
				Id       int
				Settings string
			}
			if err := snapTx.Model(&model.Inbound{}).Select("id", "settings").Where("id IN ?", batch).Find(&rows).Error; err != nil {
				return err
			}
			for _, row := range rows {
				rawSettingsByID[row.Id] = row.Settings
			}
		}

		driftedNodes := make(map[int]bool)
		for _, ibID := range candidateInboundIDs {
			nodeID := inboundNode[ibID]
			if driftedNodes[nodeID] {
				continue
			}
			emails := uniqueStrings(emailsByInbound[ibID])
			byEmail, ok := extractSettingsEntriesForInbound(rawSettingsByID[ibID], cachedIdx[ibID], emails)
			if !ok {
				continue
			}
			for _, email := range emails {
				rec := snapByEmail[email]
				if rec == nil {
					continue
				}
				for _, entry := range byEmail[email] {
					if (entry.CreatedAt > 0 && entry.CreatedAt != rec.CreatedAt) || entry.SubID != rec.SubID {
						driftedNodes[nodeID] = true
						break
					}
				}
				if driftedNodes[nodeID] {
					break
				}
			}
		}
		if len(driftedNodes) == 0 {
			return nil
		}

		// Load full inbound rows only for drifted nodes inside the same snapshot.
		var driftedInboundIDs []int
		for _, ibID := range candidateInboundIDs {
			if driftedNodes[inboundNode[ibID]] {
				driftedInboundIDs = append(driftedInboundIDs, ibID)
			}
		}
		inboundsByID := make(map[int]model.Inbound, len(driftedInboundIDs))
		for _, batch := range chunkInts(driftedInboundIDs, sqlInChunk) {
			var rows []model.Inbound
			if err := snapTx.Where("id IN ? AND node_id IS NOT NULL", batch).Find(&rows).Error; err != nil {
				return err
			}
			for _, row := range rows {
				inboundsByID[row.Id] = row
			}
		}
		if testHookAfterCaptureInboundsRead != nil {
			testHookAfterCaptureInboundsRead()
		}

		driftedNodeIDs := slices.Sorted(maps.Keys(driftedNodes))
		nodesByID := make(map[int]model.Node, len(driftedNodeIDs))
		for _, batch := range chunkInts(driftedNodeIDs, sqlInChunk) {
			var rows []model.Node
			if err := snapTx.Select("id", "created_at", "enable", "guid", "scheme", "address", "port",
				"base_path", "api_token", "allow_private_address", "tls_verify_mode", "pinned_cert_sha256", "outbound_tag").
				Where("id IN ?", batch).Find(&rows).Error; err != nil {
				return err
			}
			for _, row := range rows {
				decryptToken(&row)
				if row.Guid != "" {
					nodesByID[row.Id] = row
				}
			}
		}
		if len(nodesByID) == 0 {
			return nil
		}

		// Verify exact wire fingerprint and move fences strictly on the snapshot rows.
		exactInbounds := make(map[int]map[string][]provenSettingsEntry, len(inboundsByID))
		for _, ibID := range driftedInboundIDs {
			ib, ok := inboundsByID[ibID]
			if !ok || ib.NodeID == nil || ib.NodeDeliveredFp == "" {
				continue
			}
			if _, ok := nodesByID[*ib.NodeID]; !ok {
				continue
			}
			if err := inboundmove.CheckInboundFence(ctx, snapTx, ib.Id); errors.Is(err, inboundmove.ErrReserved) {
				continue
			} else if err != nil {
				return err
			}
			built, buildErr := inboundSvc.buildInboundForNodePush(snapTx, &ib)
			if buildErr != nil || runtime.InboundWireFingerprint(built, *ib.NodeID) != ib.NodeDeliveredFp {
				continue
			}
			emails := uniqueStrings(emailsByInbound[ibID])
			byEmail, parseOK := extractSettingsEntriesForInbound(ib.Settings, cachedIdx[ibID], emails)
			if !parseOK {
				continue
			}
			exactInbounds[ibID] = byEmail
		}
		if len(exactInbounds) == 0 {
			return nil
		}

		type nodeClientProjection struct {
			rec                *model.ClientRecord
			exactMinCreatedAt  int64
			exactSub           string
			exactSubAmbiguous  bool
			invalidTS          bool
			hasNonExact        bool
			exactWitnesses     []nodeDeleteInboundWitness
			capturedInboundIDs map[int]struct{}
		}
		projections := make(map[nodeDeleteIdentityKey]*nodeClientProjection)
		for _, link := range links {
			rec := snapByID[link.ClientID]
			if rec == nil || !driftedNodes[link.NodeID] {
				continue
			}
			if _, ok := nodesByID[link.NodeID]; !ok {
				continue
			}
			key := nodeDeleteIdentityKey{nodeID: link.NodeID, email: rec.Email}
			proj := projections[key]
			if proj == nil {
				proj = &nodeClientProjection{
					rec:                rec,
					capturedInboundIDs: make(map[int]struct{}),
				}
				projections[key] = proj
			}
			proj.capturedInboundIDs[link.InboundID] = struct{}{}

			byEmail, exact := exactInbounds[link.InboundID]
			if !exact || link.Incarnation == "" || link.NodeDeliveredFp == "" {
				proj.hasNonExact = true
				continue
			}
			entries := byEmail[rec.Email]
			if len(entries) == 0 {
				proj.hasNonExact = true
				continue
			}
			proj.exactWitnesses = append(proj.exactWitnesses, nodeDeleteInboundWitness{
				inboundID:        link.InboundID,
				nodeID:           link.NodeID,
				incarnation:      link.Incarnation,
				snapshotRevision: link.SnapshotRevision,
				deliveredFP:      link.NodeDeliveredFp,
			})
			for _, entry := range entries {
				if entry.SubID == "" {
					proj.exactSubAmbiguous = true
				} else if proj.exactSub == "" {
					proj.exactSub = entry.SubID
				} else if proj.exactSub != entry.SubID {
					proj.exactSubAmbiguous = true
				}
				if entry.CreatedAt <= 0 {
					continue
				}
				if entry.CreatedAt < rec.CreatedAt {
					proj.invalidTS = true
					continue
				}
				if proj.exactMinCreatedAt == 0 || entry.CreatedAt < proj.exactMinCreatedAt {
					proj.exactMinCreatedAt = entry.CreatedAt
				}
			}
		}

		for key, proj := range projections {
			if proj.invalidTS || len(proj.exactWitnesses) == 0 {
				continue
			}
			node, ok := nodesByID[key.nodeID]
			if !ok {
				continue
			}
			var provenTS int64
			var provenSub string
			var requireAll bool
			switch {
			case proj.exactMinCreatedAt > 0 && !proj.exactSubAmbiguous && proj.exactSub == proj.rec.SubID:
				provenTS = proj.exactMinCreatedAt
				provenSub = proj.rec.SubID
			case proj.exactMinCreatedAt > 0 && !proj.exactSubAmbiguous && !proj.hasNonExact && proj.exactSub != "":
				provenTS = proj.exactMinCreatedAt
				provenSub = proj.exactSub
				requireAll = true
			default:
				continue
			}
			provenID := (&model.ClientRecord{
				Email:     proj.rec.Email,
				CreatedAt: provenTS,
				SubID:     provenSub,
			}).ClientDeleteIdentity()
			if provenID == "" || provenID == proj.rec.ClientDeleteIdentity() {
				continue
			}
			if plan == nil {
				plan = &nodeDeleteProvenPlan{
					entries:   make(map[nodeDeleteIdentityKey]nodeDeleteProvenIdentity),
					committed: make(map[nodeDeleteIdentityKey]*nodeDeleteCommittedState),
				}
			}
			plan.entries[key] = nodeDeleteProvenIdentity{
				dbGeneration:       dbGen,
				clientID:           proj.rec.Id,
				canonicalTS:        proj.rec.CreatedAt,
				canonicalSub:       proj.rec.SubID,
				node:               node,
				identity:           provenID,
				witnesses:          proj.exactWitnesses,
				capturedInboundIDs: proj.capturedInboundIDs,
				requireAll:         requireAll,
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if database.ConnectionGeneration() != dbGen {
		return nil, nil
	}
	if testHookAfterDeleteProvenCapture != nil {
		testHookAfterDeleteProvenCapture()
	}
	return plan, nil
}

// verifyBeforeMutation revalidates lightweight witnesses inside the detach
// transaction before any settings or membership mutation occurs.
func (p *nodeDeleteProvenPlan) verifyBeforeMutation(tx *gorm.DB, nodeID, currentInboundID int, emails []string) (nodeDeleteVerifiedMap, error) {
	if p == nil || nodeID <= 0 || len(emails) == 0 {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	type candidate struct {
		email string
		proof nodeDeleteProvenIdentity
		prev  *nodeDeleteCommittedState
	}
	var cands []candidate
	for _, email := range emails {
		key := nodeDeleteIdentityKey{nodeID: nodeID, email: email}
		proof, ok := p.entries[key]
		if !ok {
			continue
		}
		cands = append(cands, candidate{email: email, proof: proof, prev: p.committed[key]})
	}
	if len(cands) == 0 {
		return nil, nil
	}

	curGen := database.ConnectionGeneration()
	currentNode, err := loadNodeEnrollmentRow(tx, nodeID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if currentNode.Guid == "" {
		return nil, nil
	}

	ctx := tx.Statement.Context
	if ctx == nil {
		ctx = context.Background()
	}

	candEmails := make([]string, 0, len(cands))
	for _, c := range cands {
		candEmails = append(candEmails, c.email)
	}
	clientsByEmail := make(map[string]model.ClientRecord, len(cands))
	for _, batch := range chunkStrings(candEmails, sqlInChunk) {
		var rows []model.ClientRecord
		if err := tx.Select("id", "email", "created_at", "sub_id").Where("email IN ?", batch).Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, r := range rows {
			clientsByEmail[r.Email] = r
		}
	}

	// Collect all witness inbound IDs still needing lightweight revalidation.
	witnessInboundSet := make(map[int]struct{})
	var subsequentEmails []string
	for _, c := range cands {
		if c.prev != nil {
			subsequentEmails = append(subsequentEmails, c.email)
		}
		for _, w := range c.proof.witnesses {
			if c.prev != nil {
				if _, alreadyDetached := c.prev.detachedInbounds[w.inboundID]; alreadyDetached {
					continue
				}
			}
			witnessInboundSet[w.inboundID] = struct{}{}
		}
	}

	type inboundWitnessRow struct {
		Id               int
		NodeID           *int
		SnapshotRevision string
		NodeDeliveredFp  string
	}
	inboundsByID := make(map[int]inboundWitnessRow, len(witnessInboundSet))
	witnessIDs := slices.Sorted(maps.Keys(witnessInboundSet))
	for _, batch := range chunkInts(witnessIDs, sqlInChunk) {
		var rows []inboundWitnessRow
		if err := tx.Table("inbounds").
			Select("id, node_id, snapshot_revision, node_delivered_fp").
			Where("id IN ?", batch).Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, r := range rows {
			inboundsByID[r.Id] = r
		}
	}

	fencedInbounds := make(map[int]bool, len(witnessIDs))
	for _, ibID := range witnessIDs {
		if err := inboundmove.CheckInboundFence(ctx, tx, ibID); errors.Is(err, inboundmove.ErrReserved) {
			fencedInbounds[ibID] = true
		} else if err != nil {
			return nil, err
		}
	}

	existingQueues := make(map[string]model.NodePendingClientDelete, len(subsequentEmails))
	for _, batch := range chunkStrings(subsequentEmails, sqlInChunk) {
		var rows []model.NodePendingClientDelete
		if err := tx.Where("node_id = ? AND email IN ?", nodeID, batch).Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, r := range rows {
			existingQueues[r.Email] = r
		}
	}

	var verified nodeDeleteVerifiedMap
	for _, c := range cands {
		if c.proof.dbGeneration != curGen {
			continue
		}
		if !runtime.SameNodeBinding(&c.proof.node, &currentNode) || currentNode.Guid != c.proof.node.Guid {
			continue
		}
		rec, ok := clientsByEmail[c.email]
		if !ok || rec.Id != c.proof.clientID || rec.CreatedAt != c.proof.canonicalTS || rec.SubID != c.proof.canonicalSub {
			continue
		}

		// Load current links on this node for this client (small indexed lookup).
		var curLinks []struct {
			InboundID   int
			Incarnation string
		}
		if err := tx.Table("client_inbounds").
			Select("client_inbounds.inbound_id, client_inbounds.incarnation").
			Joins("JOIN inbounds ON inbounds.id = client_inbounds.inbound_id").
			Where("client_inbounds.client_id = ? AND inbounds.node_id = ?", rec.Id, nodeID).
			Scan(&curLinks).Error; err != nil {
			return nil, err
		}
		curIncarnation := make(map[int]string, len(curLinks))
		foreignInbound := false
		for _, l := range curLinks {
			curIncarnation[l.InboundID] = l.Incarnation
			if _, known := c.proof.capturedInboundIDs[l.InboundID]; !known {
				foreignInbound = true
			}
		}

		valid := true
		if c.prev == nil {
			if c.proof.requireAll && (foreignInbound || len(curLinks) != len(c.proof.witnesses)) {
				valid = false
			}
		} else {
			if foreignInbound {
				valid = false
			} else if _, knownCurrent := c.proof.capturedInboundIDs[currentInboundID]; !knownCurrent {
				valid = false
			} else if row, exists := existingQueues[c.email]; exists {
				if row.Generation != c.prev.generation ||
					row.Identity != c.prev.primaryIdentity ||
					row.ClientId != c.proof.clientID ||
					row.RemoteRecord != nil ||
					row.RecoveryState != "" {
					valid = false
				}
			}
			if valid {
				for detachedID := range c.prev.detachedInbounds {
					if curIncarnation[detachedID] != "" {
						valid = false
						break
					}
				}
			}
		}
		if !valid {
			continue
		}

		for _, w := range c.proof.witnesses {
			if c.prev != nil {
				if _, alreadyDetached := c.prev.detachedInbounds[w.inboundID]; alreadyDetached {
					continue
				}
			}
			ibRow, exists := inboundsByID[w.inboundID]
			if !exists || ibRow.NodeID == nil || *ibRow.NodeID != w.nodeID ||
				ibRow.SnapshotRevision != w.snapshotRevision ||
				ibRow.NodeDeliveredFp == "" || ibRow.NodeDeliveredFp != w.deliveredFP ||
				fencedInbounds[w.inboundID] ||
				curIncarnation[w.inboundID] == "" || curIncarnation[w.inboundID] != w.incarnation {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}

		if verified == nil {
			verified = make(nodeDeleteVerifiedMap)
		}
		verified[c.email] = nodeDeleteVerifiedFallback{
			node:     currentNode,
			identity: c.proof.identity,
		}
	}
	return verified, nil
}

// recordCommitted runs on the writer in commit order after a detach transaction
// commits so sibling detaches in the same delete request recognize their own queue row.
func (p *nodeDeleteProvenPlan) recordCommitted(inboundID int, rows []model.NodePendingClientDelete) {
	if p == nil || len(rows) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, row := range rows {
		key := nodeDeleteIdentityKey{nodeID: row.NodeId, email: row.Email}
		if _, tracked := p.entries[key]; !tracked {
			continue
		}
		if row.FallbackIdentity == "" {
			delete(p.committed, key)
			continue
		}
		st := p.committed[key]
		if st == nil {
			st = &nodeDeleteCommittedState{detachedInbounds: make(map[int]struct{})}
			p.committed[key] = st
		}
		st.generation = row.Generation
		st.primaryIdentity = row.Identity
		st.detachedInbounds[inboundID] = struct{}{}
	}
}

func queueNodeClientDeletes(tx *gorm.DB, nodeID *int, emails []string, verified ...nodeDeleteVerifiedMap) ([]model.NodePendingClientDelete, error) {
	if nodeID == nil || len(emails) == 0 {
		return nil, nil
	}
	clients := make(map[string]model.ClientRecord, len(emails))
	for _, batch := range chunkStrings(emails, sqlInChunk) {
		var records []model.ClientRecord
		if err := tx.Select("id", "email", "created_at", "sub_id").
			Where("email IN ?", batch).Find(&records).Error; err != nil {
			return nil, err
		}
		for _, record := range records {
			clients[record.Email] = record
		}
	}
	var verifiedMap nodeDeleteVerifiedMap
	if len(verified) > 0 {
		verifiedMap = verified[0]
	}
	generation := uuid.NewString()
	queuedAt := time.Now().UnixMilli()
	rows := make([]model.NodePendingClientDelete, 0, len(emails))
	for _, email := range emails {
		client := clients[email]
		identity := client.ClientDeleteIdentity()
		fallbackIdentity := ""
		if identity != "" {
			if vf, ok := verifiedMap[email]; ok {
				fallbackIdentity = formatScopedDeleteFallback(vf.identity, &vf.node, generation, identity)
			}
		}
		rows = append(rows, model.NodePendingClientDelete{
			NodeId: *nodeID, Email: email, ClientId: client.Id, Generation: generation,
			Identity: identity, FallbackIdentity: fallbackIdentity, QueuedAt: queuedAt,
		})
	}
	err := tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "node_id"}, {Name: "email"}},
		DoUpdates: clause.AssignmentColumns([]string{"client_id", "generation", "last_attempt_at", "identity", "fallback_identity", "remote_record", "remote_version", "queued_at", "recovery_state"}),
	}).CreateInBatches(rows, 200).Error
	if err != nil {
		return nil, err
	}
	if err := database.ClearNodeClientReplicasForFullDeleteTx(tx, *nodeID, emails); err != nil {
		return nil, err
	}
	return rows, nil
}

func sameNodeClientDelete(db *gorm.DB, row model.NodePendingClientDelete) *gorm.DB {
	return db.Model(&model.NodePendingClientDelete{}).
		Where("node_pending_client_deletes.node_id = ? AND node_pending_client_deletes.email = ? AND node_pending_client_deletes.generation = ?",
			row.NodeId, row.Email, row.Generation)
}

// verifyNodeDeleteFallback checks durable scope, enrollment, and live peer panelGuid
// before permitting a second BindClientDelete attempt.
func verifyNodeDeleteFallback(ctx context.Context, db *gorm.DB, remote *runtime.Remote, row model.NodePendingClientDelete, primaryIdentity, encoded string) (fallbackDigest string, allow bool, clearObsolete bool, err error) {
	fb, scope, ok := parseScopedDeleteFallback(encoded)
	if !ok || fb == primaryIdentity {
		return "", false, true, nil
	}
	currentNode, loadErr := loadNodeEnrollmentRow(db, row.NodeId)
	if errors.Is(loadErr, gorm.ErrRecordNotFound) {
		return "", false, true, nil
	}
	if loadErr != nil {
		return "", false, false, loadErr
	}
	if currentNode.Guid == "" {
		return "", false, true, nil
	}
	expectedScope := nodeDeleteFallbackScopeHash(&currentNode, row.Generation, primaryIdentity)
	if expectedScope == "" || scope != expectedScope {
		return "", false, true, nil
	}
	if !remote.MatchesDeliveryEnrollment(&currentNode) {
		return "", false, false, errDeliveredFingerprintStale
	}
	liveGuid, guidErr := remote.FetchPanelGuid(ctx)
	if guidErr != nil {
		return "", false, false, guidErr
	}
	if liveGuid == "" {
		return "", false, false, nil
	}
	if liveGuid != currentNode.Guid {
		return "", false, true, nil
	}
	return fb, true, false, nil
}

// applyNodeClientDelete runs under the node-wide turn. Later attached clients
// push after this turn or are restored by the dirty generation on reconcile.
func applyNodeClientDelete(ctx context.Context, rt runtime.Runtime, row model.NodePendingClientDelete) (runtime.ClientApplyResult, bool, error) {
	db := database.GetDB().WithContext(ctx)
	var target struct {
		Desired          bool
		FallbackIdentity string
		RemoteRecord     *int
		RemoteVersion    string
		RecoveryState    string
	}
	result := sameNodeClientDelete(db, row).
		Select("EXISTS (" +
			"SELECT 1 FROM client_inbounds JOIN inbounds ON inbounds.id = client_inbounds.inbound_id " +
			"WHERE client_inbounds.client_id = clients.id AND inbounds.node_id = node_pending_client_deletes.node_id) AS desired, " +
			"node_pending_client_deletes.fallback_identity, node_pending_client_deletes.remote_record, node_pending_client_deletes.remote_version, node_pending_client_deletes.recovery_state").
		Joins("LEFT JOIN clients ON clients.email = node_pending_client_deletes.email").
		Limit(1).Scan(&target)
	if result.Error != nil || result.RowsAffected == 0 {
		return runtime.ClientApplyResult{}, false, result.Error
	}
	// Only a desired attachment on this node supersedes its pending delete.
	// Recreating the email elsewhere must not leave the old node record behind.
	var applied runtime.ClientApplyResult
	if !target.Desired {
		var err error
		remote, isRemote := rt.(*runtime.Remote)
		bound := target.RemoteRecord != nil
		if isRemote && !bound {
			bound, err = remote.SupportsBoundClientDelete(ctx)
			if err != nil {
				return applied, false, err
			}
		}
		if isRemote && bound {
			if target.RemoteRecord == nil {
				identity, err := recoverQueuedDeleteIdentity(db, row)
				if err != nil {
					return applied, false, err
				}
				record, version, bindErr := remote.BindClientDelete(ctx, row.Email, identity)
				if errors.Is(bindErr, runtime.ErrNodeDeleteBindingMismatch) &&
					identity != "" && target.FallbackIdentity != "" {
					fallbackDigest, allow, clearObsolete, verifyErr := verifyNodeDeleteFallback(ctx, db, remote, row, identity, target.FallbackIdentity)
					if clearObsolete {
						_ = sameNodeClientDelete(db, row).Update("fallback_identity", "").Error
					}
					if verifyErr != nil {
						return applied, false, verifyErr
					}
					if allow {
						record, version, bindErr = remote.BindClientDelete(ctx, row.Email, fallbackDigest)
						if bindErr == nil {
							identity = fallbackDigest
						}
					}
				}
				if bindErr != nil {
					if errors.Is(bindErr, runtime.ErrNodeDeleteOriginalUnknown) {
						bindErr = errors.Join(bindErr, quarantineNodeClientDelete(db, row, "original_identity_unavailable"))
					} else if errors.Is(bindErr, runtime.ErrNodeDeleteBindingMismatch) {
						bindErr = errors.Join(bindErr, quarantineNodeClientDelete(db, row, "receiver_identity_mismatch"))
					}
					return applied, false, bindErr
				}
				bound := sameNodeClientDelete(db, row).Updates(map[string]any{
					"identity": identity, "fallback_identity": "", "remote_record": record, "remote_version": version, "recovery_state": "",
				})
				if bound.Error != nil || bound.RowsAffected == 0 {
					return applied, false, bound.Error
				}
				target.RemoteRecord = &record
				target.RemoteVersion = version
			}
			applied, err = remote.DeleteBoundClient(ctx, row.Email, target.RemoteVersion, *target.RemoteRecord)
		} else if target.RecoveryState != "" {
			if row.QueuedAt == 0 && row.Identity == "" {
				return applied, false, runtime.ErrMigratedDeleteNeedsBoundPeer
			}
			return applied, false, runtime.ErrQuarantinedDeleteNeedsBoundPeer
		} else if row.QueuedAt == 0 && row.Identity == "" {
			return applied, false, errors.Join(runtime.ErrMigratedDeleteNeedsBoundPeer, quarantineNodeClientDelete(db, row, "bound_peer_required"))
		} else if isRemote {
			applied, err = remote.DeleteLegacyClient(ctx, row.Email)
		} else {
			applied, err = rt.DeleteClient(ctx, row.Email)
		}
		if err != nil {
			return applied, false, err
		}
		if applied.DownstreamPending {
			return applied, true, nil
		}
	}
	return applied, !target.Desired, sameNodeClientDelete(db, row).Delete(&model.NodePendingClientDelete{}).Error
}

// Only the original local primary key can supply evidence for a migrated row.
func recoverQueuedDeleteIdentity(db *gorm.DB, row model.NodePendingClientDelete) (string, error) {
	if row.Identity != "" || row.QueuedAt != 0 || row.ClientId <= 0 {
		return row.Identity, nil
	}
	var original model.ClientRecord
	err := db.Select("id", "email", "created_at", "sub_id").Where("id = ? AND email = ?", row.ClientId, row.Email).Take(&original).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", nil
	}
	return original.ClientDeleteIdentity(), err
}

func quarantineNodeClientDelete(db *gorm.DB, row model.NodePendingClientDelete, state string) error {
	return sameNodeClientDelete(db, row).Update("recovery_state", state).Error
}

const (
	nodeClientDeletePage       = 200
	nodeClientDeleteRetryDelay = 30 * time.Second
	nodeClientDeleteProbeDelay = 5 * time.Minute
)

const nodeDeleteRetryDue = "last_attempt_at + CASE WHEN recovery_state = '' THEN CAST(? AS BIGINT) ELSE CAST(? AS BIGINT) END"

var ErrNodeClientDeleteCoolingDown = errors.New("node client deletes awaiting the next retry window")

type nodeClientDeleteCooldown struct{ until time.Time }

func (e *nodeClientDeleteCooldown) Error() string { return ErrNodeClientDeleteCoolingDown.Error() }
func (e *nodeClientDeleteCooldown) Unwrap() error { return ErrNodeClientDeleteCoolingDown }

type nodeClientDeleteDeliveryError struct{ cause error }

func (e *nodeClientDeleteDeliveryError) Error() string {
	return "deliver node client deletes: " + runtime.ClientDeleteFailure(e.cause)
}

func (e *nodeClientDeleteDeliveryError) Unwrap() error { return e.cause }

// NodeClientDeleteRetryAt returns a deferral only if no independent failure was joined with it.
func NodeClientDeleteRetryAt(err error) time.Time {
	var cooldown *nodeClientDeleteCooldown
	if OnlyNodeClientDeleteCoolingDown(err) && errors.As(err, &cooldown) {
		return cooldown.until
	}
	return time.Time{}
}

// OnlyNodeClientDeleteCoolingDown excludes independent failures joined by reconciliation.
func OnlyNodeClientDeleteCoolingDown(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		for _, cause := range causes {
			if !OnlyNodeClientDeleteCoolingDown(cause) {
				return false
			}
		}
		return len(causes) != 0
	}
	if cause := errors.Unwrap(err); cause != nil {
		return OnlyNodeClientDeleteCoolingDown(cause)
	}
	return errors.Is(err, ErrNodeClientDeleteCoolingDown)
}

// Reconciliation holds the exclusive node turn while delivering one bounded
// page. A failed page keeps the node dirty so snapshots cannot readopt clients.
func deliverNodeClientDeletes(ctx context.Context, nodeID int, rt runtime.Runtime, fences nodeMoveFences) error {
	db := database.GetDB().WithContext(ctx)
	var rows []model.NodePendingClientDelete
	now := time.Now()
	eligible := db.Where("node_id = ? AND last_attempt_at <= ? AND (recovery_state = '' OR last_attempt_at <= ?)", nodeID,
		now.Add(-nodeClientDeleteRetryDelay).UnixNano(), now.Add(-nodeClientDeleteProbeDelay).UnixNano())
	if len(fences.inbounds) > 0 {
		eligible = eligible.Where("LOWER(email) NOT IN (?)", fences.clientMemberships(db).Select("LOWER(client.email)"))
	}
	if err := eligible.Order("last_attempt_at, email").
		Limit(nodeClientDeletePage).Find(&rows).Error; err != nil {
		return err
	}
	if len(rows) == 0 {
		return pendingNodeClientDeletes(db, nodeID)
	}
	sendCtx, cancel := context.WithTimeout(ctx, nodeClientPushTimeout)
	defer cancel()
	var firstErr error
	for _, row := range rows {
		if err := sendCtx.Err(); err != nil {
			return errors.Join(firstErr, err)
		}
		// Record the turn before the RPC so a timed-out reply still has a retry window.
		if err := sameNodeClientDelete(db, row).Update("last_attempt_at", time.Now().UnixNano()).Error; err != nil {
			return errors.Join(firstErr, err)
		}
		applied, _, err := applyNodeClientDelete(sendCtx, rt, row)
		if applied.DownstreamPending && err == nil {
			err = applied.DeletePendingReason
		}
		if err != nil {
			if firstErr == nil {
				firstErr = &nodeClientDeleteDeliveryError{cause: err}
			}
			if sendCtx.Err() != nil {
				break
			}
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return pendingNodeClientDeletes(db, nodeID)
}

func pendingNodeClientDeletes(db *gorm.DB, nodeID int) error {
	var backlog struct {
		Remaining   int
		Quarantined int
		Oldest      int64
		NextTurn    int64
	}
	if err := db.Model(&model.NodePendingClientDelete{}).Where("node_id = ?", nodeID).
		Select("COUNT(*) AS remaining, COUNT(*) FILTER (WHERE recovery_state <> '') AS quarantined, "+
			"COALESCE(MIN(NULLIF(queued_at, 0)), 0) AS oldest, COALESCE(MIN("+nodeDeleteRetryDue+"), 0) AS next_turn",
			nodeClientDeleteRetryDelay.Nanoseconds(), nodeClientDeleteProbeDelay.Nanoseconds()).
		Scan(&backlog).Error; err != nil {
		return err
	}
	if backlog.Remaining != 0 {
		var age int64
		if backlog.Oldest != 0 {
			age = max(time.Now().UnixMilli()-backlog.Oldest, 0)
		}
		logger.Debugf("node delete backlog: node_id=%d pending=%d quarantined=%d oldest_ms=%d", nodeID, backlog.Remaining, backlog.Quarantined, age)
		return &nodeClientDeleteCooldown{until: time.Unix(0, backlog.NextTurn)}
	}
	return nil
}
