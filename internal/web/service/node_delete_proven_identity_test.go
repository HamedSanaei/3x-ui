package service

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/mhsanaei/3x-ui/v3/internal/database"
	"github.com/mhsanaei/3x-ui/v3/internal/database/inboundmove"
	"github.com/mhsanaei/3x-ui/v3/internal/database/model"
	"github.com/mhsanaei/3x-ui/v3/internal/util/wirecodec"
	"github.com/mhsanaei/3x-ui/v3/internal/web/runtime"
)

func seedConfirmedRemoteInbound(t *testing.T, nodeID, port int, clients []model.Client) *model.Inbound {
	t.Helper()
	ib := nodeInbound(t, nodeID, port, clients)
	db := database.GetDB()
	var fresh model.Inbound
	if err := db.Take(&fresh, ib.Id).Error; err != nil {
		t.Fatalf("reload inbound %d: %v", ib.Id, err)
	}
	built, err := (&InboundService{}).buildInboundForNodePush(db, &fresh)
	if err != nil {
		t.Fatalf("buildInboundForNodePush %d: %v", ib.Id, err)
	}
	fp := runtime.InboundWireFingerprint(built, nodeID)
	if err := setInboundDeliveredFingerprintTx(db, ib.Id, nodeID, fp); err != nil {
		t.Fatalf("setInboundDeliveredFingerprintTx %d: %v", ib.Id, err)
	}
	fresh.NodeDeliveredFp = fp
	return &fresh
}

func seedOfflineNode(t *testing.T, name, guid string) *model.Node {
	t.Helper()
	node := &model.Node{
		Name: name, Scheme: "http", Address: "127.0.0.1", Port: 2096, BasePath: "/",
		ApiToken: "tok-" + name, Enable: true, Status: "offline", Guid: guid, AllowPrivateAddress: true,
	}
	if err := database.GetDB().Create(node).Error; err != nil {
		t.Fatalf("create node %s: %v", name, err)
	}
	return node
}

func requirePendingDeleteIdentities(t *testing.T, nodeID int, email, wantIdentity, wantFallbackDigest string) model.NodePendingClientDelete {
	t.Helper()
	var row model.NodePendingClientDelete
	if err := database.GetDB().Where("node_id = ? AND email = ?", nodeID, email).Take(&row).Error; err != nil {
		t.Fatalf("load pending delete node=%d email=%q: %v", nodeID, email, err)
	}
	if row.Identity != wantIdentity {
		t.Fatalf("pending delete node=%d email=%q identity=%q, want %q", nodeID, email, row.Identity, wantIdentity)
	}
	if wantFallbackDigest == "" {
		if row.FallbackIdentity != "" {
			t.Fatalf("pending delete node=%d email=%q fallback_identity=%q, want empty", nodeID, email, row.FallbackIdentity)
		}
		return row
	}
	fb, scope, ok := parseScopedDeleteFallback(row.FallbackIdentity)
	if !ok || fb != wantFallbackDigest {
		t.Fatalf("pending delete node=%d email=%q fallback_identity=%q (parsed=%q ok=%t), want scoped digest %q",
			nodeID, email, row.FallbackIdentity, fb, ok, wantFallbackDigest)
	}
	node, err := loadNodeEnrollmentRow(database.GetDB(), nodeID)
	if err != nil {
		t.Fatalf("load node %d for scope check: %v", nodeID, err)
	}
	if wantScope := nodeDeleteFallbackScopeHash(&node, row.Generation, row.Identity); scope != wantScope {
		t.Fatalf("pending delete scope=%q, want %q", scope, wantScope)
	}
	if node.ApiToken != "" && strings.Contains(row.FallbackIdentity, node.ApiToken) {
		t.Fatalf("fallback_identity leaked raw node credential")
	}
	return row
}

type boundDeleteStubPeer struct {
	appliedSettings chan string
	srv             *httptest.Server
	node            *model.Node
	remote          *runtime.Remote
	bindCalls       atomic.Int32
	deleteCalls     atomic.Int32
	pendingOnce     atomic.Bool
	loseReply       atomic.Bool
	onStatus        func()
	guidMu          sync.RWMutex
	liveGuid        string
}

func (p *boundDeleteStubPeer) setLiveGuid(guid string) {
	p.guidMu.Lock()
	p.liveGuid = guid
	p.guidMu.Unlock()
}

func (p *boundDeleteStubPeer) getLiveGuid() string {
	p.guidMu.RLock()
	defer p.guidMu.RUnlock()
	return p.liveGuid
}

func startBoundDeleteStubPeer(t *testing.T, stored map[string]model.ClientRecord) *boundDeleteStubPeer {
	t.Helper()
	peer := &boundDeleteStubPeer{appliedSettings: make(chan string, 1)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(wirecodec.CapsHeader, wirecodec.CapBoundClientDelete+","+wirecodec.CapClientDeleteOutcome)
		email := r.URL.Query().Get("email")
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/panel/api/server/status"):
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": map[string]any{"panelGuid": peer.getLiveGuid()}})
			peer.guidMu.RLock()
			fn := peer.onStatus
			peer.guidMu.RUnlock()
			if fn != nil {
				fn()
			}
		case r.Method == http.MethodGet && (strings.HasPrefix(r.URL.Path, "/panel/api/inbounds/catalog") || strings.HasPrefix(r.URL.Path, "/panel/api/inbounds/list")):
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": []any{}})
		case r.Method == http.MethodPost && r.URL.Path == "/panel/api/inbounds/add":
			select {
			case peer.appliedSettings <- r.FormValue("settings"):
			default:
				t.Error("unexpected second full reconcile")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/panel/api/clients/get"):
			peer.bindCalls.Add(1)
			wantID := r.URL.Query().Get("deleteBinding")
			rec, ok := stored[email]
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": map[string]any{"deleteRecordId": 0, "deleteVersion": ""}})
				return
			}
			if wantID == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "msg": "original unknown", "obj": map[string]any{"deleteBindingState": "original_identity_unavailable"}})
				return
			}
			if rec.ClientDeleteIdentity() != wantID {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "msg": "identity mismatch", "obj": map[string]any{"deleteBindingState": "receiver_identity_mismatch"}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"success": true,
				"obj":     map[string]any{"deleteRecordId": rec.Id, "deleteVersion": rec.ClientDeleteVersion()},
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/panel/api/clients/del"):
			peer.deleteCalls.Add(1)
			version := r.URL.Query().Get("identity")
			recID, _ := strconv.Atoi(r.URL.Query().Get("recordId"))
			rec, ok := stored[email]
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": map[string]any{"deleteOutcome": "verified_absent"}})
				return
			}
			if rec.Id != recID || rec.ClientDeleteVersion() != version {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{"success": false, "msg": "incarnation changed"})
				return
			}
			if peer.pendingOnce.Swap(false) {
				_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": map[string]any{"deleteOutcome": "pending", "deletePendingReason": "downstream_pending"}})
				return
			}
			delete(stored, email)
			if peer.loseReply.Swap(false) {
				panic(http.ErrAbortHandler)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"success": true, "obj": map[string]any{"deleteOutcome": "applied"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	guid := "guid-stub-" + strconv.Itoa(port)
	peer.setLiveGuid(guid)
	node := &model.Node{
		Name: "stub-peer-" + strconv.Itoa(port), Scheme: "http", Address: u.Hostname(), Port: port, BasePath: "/",
		ApiToken: "stub-tok-secret-" + strconv.Itoa(port), Enable: true, Status: "offline", Guid: guid, AllowPrivateAddress: true,
	}
	if err := database.GetDB().Create(node).Error; err != nil {
		t.Fatalf("create stub node: %v", err)
	}
	peer.srv = srv
	peer.node = node
	peer.remote = runtime.NewRemote(node, nil)
	return peer
}

func TestNodeDeleteHistoricalEarlierCreatedAtDrift(t *testing.T) {
	const (
		laterTS   = int64(1750000000000)
		earlierTS = int64(1700000000000)
		newerTS   = int64(1760000000000)
	)

	t.Run("single_and_bulk_delete_use_confirmed_node_fallback_and_deliver", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		peerAStored := map[string]model.ClientRecord{
			"drift-import@x":  {Id: 101, Email: "drift-import@x", CreatedAt: laterTS, SubID: "sub-import", UUID: "11111111-1111-4111-8111-111111111111"},
			"drift-readd@x":   {Id: 102, Email: "drift-readd@x", CreatedAt: laterTS, SubID: "sub-readd", UUID: "22222222-2222-4222-8222-222222222222"},
			"drift-bulk@x":    {Id: 103, Email: "drift-bulk@x", CreatedAt: laterTS, SubID: "sub-bulk", UUID: "33333333-3333-4333-8333-333333333333"},
			"drift-upd-ib@x":  {Id: 104, Email: "drift-upd-ib@x", CreatedAt: laterTS, SubID: "sub-updib", UUID: "44444444-4444-4444-8444-444444444444"},
			"drift-bulkdel@x": {Id: 105, Email: "drift-bulkdel@x", CreatedAt: laterTS, SubID: "sub-bulkdel", UUID: "55555555-5555-4555-8555-555555555555"},
		}
		peerA := startBoundDeleteStubPeer(t, peerAStored)
		nodeB := seedOfflineNode(t, "drift-node-b", "guid-drift-b")

		// Put each single-deleted client on its own exact-confirmed inbound (plus bulk group on one).
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34101, []model.Client{{ID: peerAStored["drift-import@x"].UUID, Email: "drift-import@x", SubID: "sub-import", Enable: true, CreatedAt: laterTS}})
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34102, []model.Client{{ID: peerAStored["drift-readd@x"].UUID, Email: "drift-readd@x", SubID: "sub-readd", Enable: true, CreatedAt: laterTS}})
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34103, []model.Client{{ID: peerAStored["drift-bulk@x"].UUID, Email: "drift-bulk@x", SubID: "sub-bulk", Enable: true, CreatedAt: laterTS}})
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34104, []model.Client{{ID: peerAStored["drift-upd-ib@x"].UUID, Email: "drift-upd-ib@x", SubID: "sub-updib", Enable: true, CreatedAt: laterTS}})
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34105, []model.Client{{ID: peerAStored["drift-bulkdel@x"].UUID, Email: "drift-bulkdel@x", SubID: "sub-bulkdel", Enable: true, CreatedAt: laterTS}})
		ibB := seedConfirmedRemoteInbound(t, nodeB.Id, 34106, nil)

		cs := &ClientService{}
		is := &InboundService{}

		// Producer 1: historical inbound import onto node B with earlier CreatedAt.
		importSettingsBytes, mErr := json.Marshal(map[string]any{
			"decryption": "none",
			"clients": []model.Client{
				{ID: peerAStored["drift-import@x"].UUID, Email: "drift-import@x", SubID: "sub-import", Enable: true, CreatedAt: earlierTS},
				{ID: peerAStored["drift-bulkdel@x"].UUID, Email: "drift-bulkdel@x", SubID: "sub-bulkdel", Enable: true, CreatedAt: earlierTS},
			},
		})
		if mErr != nil {
			t.Fatal(mErr)
		}
		if _, _, err := is.AddInbound(&model.Inbound{
			UserId: 1, NodeID: &nodeB.Id, Tag: "import-b-hist", Enable: true, Listen: "127.0.0.1",
			Port: 34107, Protocol: model.VLESS, Settings: string(importSettingsBytes),
			StreamSettings: `{"network":"tcp","security":"none"}`, Sniffing: `{"enabled":false}`,
		}); err != nil {
			t.Fatalf("AddInbound import: %v", err)
		}

		// Producer 2: permitted re-add via Create with explicit earlier CreatedAt.
		if _, err := cs.Create(is, &ClientCreatePayload{
			Client:     model.Client{Email: "drift-readd@x", SubID: "sub-readd", Enable: true, CreatedAt: earlierTS},
			InboundIds: []int{ibB.Id},
		}); err != nil {
			t.Fatalf("Create re-add: %v", err)
		}

		// Producer 3: permitted re-add via BulkCreate with explicit earlier CreatedAt.
		bulkRes, _, err := cs.BulkCreate(is, []ClientCreatePayload{{
			Client:     model.Client{Email: "drift-bulk@x", SubID: "sub-bulk", Enable: true, CreatedAt: earlierTS},
			InboundIds: []int{ibB.Id},
		}})
		if err != nil || bulkRes.Created != 1 {
			t.Fatalf("BulkCreate re-add: res=%+v err=%v", bulkRes, err)
		}

		// Producer 4: node-synced UpdateInbound saving settings with earlier CreatedAt.
		ibB2 := nodeInbound(t, nodeB.Id, 34108, nil)
		updSettingsBytes, uErr := json.Marshal(map[string]any{
			"decryption": "none",
			"clients": []model.Client{{
				ID: peerAStored["drift-upd-ib@x"].UUID, Email: "drift-upd-ib@x", SubID: "sub-updib", Enable: true, CreatedAt: earlierTS,
			}},
		})
		if uErr != nil {
			t.Fatal(uErr)
		}
		ibB2.Listen = "127.0.0.1"
		ibB2.StreamSettings = `{"network":"tcp","security":"none"}`
		ibB2.Sniffing = `{"enabled":false}`
		ibB2.Settings = string(updSettingsBytes)
		if _, _, err := (&InboundService{FromNodeSync: true}).UpdateInbound(ibB2); err != nil {
			t.Fatalf("UpdateInbound: %v", err)
		}

		// Earliest-positive canonical merge policy must remain intact.
		for email := range peerAStored {
			rec, rErr := cs.GetRecordByEmail(nil, email)
			if rErr != nil || rec.CreatedAt != earlierTS {
				t.Fatalf("canonical %s CreatedAt=%d err=%v, want %d", email, rec.CreatedAt, rErr, earlierTS)
			}
		}

		for _, email := range []string{"drift-import@x", "drift-readd@x", "drift-bulk@x", "drift-upd-ib@x"} {
			if _, err := cs.DeleteByEmail(is, email, false); err != nil {
				t.Fatalf("DeleteByEmail %s: %v", email, err)
			}
		}
		delRes, _, err := cs.BulkDelete(is, []string{"drift-bulkdel@x"}, false)
		if err != nil || delRes.Deleted != 1 {
			t.Fatalf("BulkDelete: res=%+v err=%v", delRes, err)
		}

		for email, peerRec := range peerAStored {
			wantCanonical := (&model.ClientRecord{Email: email, CreatedAt: earlierTS, SubID: peerRec.SubID}).ClientDeleteIdentity()
			wantFallbackA := peerRec.ClientDeleteIdentity()
			requirePendingDeleteIdentities(t, peerA.node.Id, email, wantCanonical, wantFallbackA)
			requirePendingDeleteIdentities(t, nodeB.Id, email, wantCanonical, "")
		}

		if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err != nil {
			t.Fatalf("deliverNodeClientDeletes nodeA: %v", err)
		}
		if len(peerAStored) != 0 {
			t.Fatalf("peer A retained clients after bound delete: %v", peerAStored)
		}
	})

	t.Run("bulk_delete_multiple_clients_on_one_confirmed_inbound_proves_all_before_first_detach", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		peerAStored := map[string]model.ClientRecord{
			"bulk-one@x": {Id: 106, Email: "bulk-one@x", CreatedAt: laterTS, SubID: "sub-b1", UUID: uuid.NewString()},
			"bulk-two@x": {Id: 107, Email: "bulk-two@x", CreatedAt: laterTS, SubID: "sub-b2", UUID: uuid.NewString()},
		}
		peerA := startBoundDeleteStubPeer(t, peerAStored)
		nodeB := seedOfflineNode(t, "bulk-same-ib-b", "guid-bulk-same-ib-b")

		seedConfirmedRemoteInbound(t, peerA.node.Id, 34111, []model.Client{
			{ID: peerAStored["bulk-one@x"].UUID, Email: "bulk-one@x", SubID: "sub-b1", Enable: true, CreatedAt: laterTS},
			{ID: peerAStored["bulk-two@x"].UUID, Email: "bulk-two@x", SubID: "sub-b2", Enable: true, CreatedAt: laterTS},
		})
		seedConfirmedRemoteInbound(t, nodeB.Id, 34112, []model.Client{
			{ID: peerAStored["bulk-one@x"].UUID, Email: "bulk-one@x", SubID: "sub-b1", Enable: true, CreatedAt: earlierTS},
			{ID: peerAStored["bulk-two@x"].UUID, Email: "bulk-two@x", SubID: "sub-b2", Enable: true, CreatedAt: earlierTS},
		})

		delRes, _, err := (&ClientService{}).BulkDelete(&InboundService{}, []string{"bulk-one@x", "bulk-two@x"}, false)
		if err != nil || delRes.Deleted != 2 {
			t.Fatalf("BulkDelete: res=%+v err=%v", delRes, err)
		}
		for email, peerRec := range peerAStored {
			wantPrimary := (&model.ClientRecord{Email: email, CreatedAt: earlierTS, SubID: peerRec.SubID}).ClientDeleteIdentity()
			requirePendingDeleteIdentities(t, peerA.node.Id, email, wantPrimary, peerRec.ClientDeleteIdentity())
		}
		if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err != nil {
			t.Fatalf("deliverNodeClientDeletes: %v", err)
		}
		if len(peerAStored) != 0 {
			t.Fatalf("peer A retained clients: %v", peerAStored)
		}
	})

	t.Run("detached_sibling_that_lowered_receiver_still_deletes_on_primary_canonical_identity", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		peerAStored := map[string]model.ClientRecord{
			"detached-x@x": {Id: 110, Email: "detached-x@x", CreatedAt: earlierTS, SubID: "sub-detx", UUID: "10101010-1010-4010-8010-101010101010"},
		}
		peerA := startBoundDeleteStubPeer(t, peerAStored)
		nodeB := seedOfflineNode(t, "detx-node-b", "guid-detx-b")

		cLater := model.Client{ID: peerAStored["detached-x@x"].UUID, Email: "detached-x@x", SubID: "sub-detx", Enable: true, CreatedAt: laterTS}
		cEarlier := cLater
		cEarlier.CreatedAt = earlierTS

		seedConfirmedRemoteInbound(t, peerA.node.Id, 34151, []model.Client{cLater})
		ibX := seedConfirmedRemoteInbound(t, peerA.node.Id, 34152, nil)
		seedConfirmedRemoteInbound(t, nodeB.Id, 34153, []model.Client{cEarlier})

		cs := &ClientService{}
		is := &InboundService{}
		rec, err := cs.GetRecordByEmail(nil, cLater.Email)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cs.Attach(is, rec.Id, []int{ibX.Id}); err != nil {
			t.Fatalf("Attach ibX: %v", err)
		}
		if _, err := cs.Detach(is, rec.Id, []int{ibX.Id}); err != nil {
			t.Fatalf("Detach ibX: %v", err)
		}
		if _, err := cs.Delete(is, rec.Id, false); err != nil {
			t.Fatalf("Delete: %v", err)
		}

		wantPrimary := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: "sub-detx"}).ClientDeleteIdentity()
		wantFallback := (&model.ClientRecord{Email: cLater.Email, CreatedAt: laterTS, SubID: "sub-detx"}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, wantFallback)

		if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err != nil {
			t.Fatalf("deliverNodeClientDeletes: %v", err)
		}
		if len(peerAStored) != 0 {
			t.Fatalf("peer A retained client after primary canonical bind: %v", peerAStored)
		}
		if got := peerA.bindCalls.Load(); got != 1 {
			t.Fatalf("bind calls = %d, want 1 (primary canonical matched immediately)", got)
		}
	})

	t.Run("unconfirmed_sibling_lost_reply_deletes_whether_receiver_kept_old_or_new_timestamp", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			receiverTS int64
			wantBinds  int32
		}{
			{"receiver_got_unconfirmed_sibling", earlierTS, 1},
			{"receiver_missed_unconfirmed_sibling", laterTS, 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				setupClientNodeOrderDB(t)
				useTestRuntimeManager(t)

				uid := uuid.NewString()
				peerAStored := map[string]model.ClientRecord{
					"lost-sib@x": {Id: 120, Email: "lost-sib@x", CreatedAt: tc.receiverTS, SubID: "sub-lostsib", UUID: uid},
				}
				peerA := startBoundDeleteStubPeer(t, peerAStored)
				nodeB := seedOfflineNode(t, "lostsib-b", "guid-lostsib-b")

				cLater := model.Client{ID: uid, Email: "lost-sib@x", SubID: "sub-lostsib", Enable: true, CreatedAt: laterTS}
				cNewer := cLater
				cNewer.CreatedAt = newerTS
				cEarlier := cLater
				cEarlier.CreatedAt = earlierTS

				seedConfirmedRemoteInbound(t, peerA.node.Id, 34201, []model.Client{cNewer})
				seedConfirmedRemoteInbound(t, peerA.node.Id, 34202, []model.Client{cLater})
				nodeInbound(t, peerA.node.Id, 34203, []model.Client{cEarlier}) // unconfirmed (NodeDeliveredFp == "")
				seedConfirmedRemoteInbound(t, nodeB.Id, 34204, []model.Client{cEarlier})

				if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, "lost-sib@x", false); err != nil {
					t.Fatalf("DeleteByEmail: %v", err)
				}
				wantPrimary := (&model.ClientRecord{Email: "lost-sib@x", CreatedAt: earlierTS, SubID: "sub-lostsib"}).ClientDeleteIdentity()
				wantFallback := (&model.ClientRecord{Email: "lost-sib@x", CreatedAt: laterTS, SubID: "sub-lostsib"}).ClientDeleteIdentity()
				requirePendingDeleteIdentities(t, peerA.node.Id, "lost-sib@x", wantPrimary, wantFallback)

				if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err != nil {
					t.Fatalf("deliverNodeClientDeletes: %v", err)
				}
				if len(peerAStored) != 0 {
					t.Fatalf("peer A retained client: %v", peerAStored)
				}
				if got := peerA.bindCalls.Load(); got != tc.wantBinds {
					t.Fatalf("bind calls = %d, want %d", got, tc.wantBinds)
				}
			})
		}
	})

	t.Run("multi_inbound_both_confirmed_with_earlier_needs_no_fallback", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		nodeA := seedOfflineNode(t, "multi-both-a", "guid-multi-both-a")
		cLater := model.Client{ID: uuid.NewString(), Email: "multi-both@x", SubID: "sub-both", Enable: true, CreatedAt: laterTS}
		cEarlier := cLater
		cEarlier.CreatedAt = earlierTS

		seedConfirmedRemoteInbound(t, nodeA.Id, 34211, []model.Client{cLater})
		seedConfirmedRemoteInbound(t, nodeA.Id, 34212, []model.Client{cEarlier})

		if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, "multi-both@x", false); err != nil {
			t.Fatalf("DeleteByEmail multi-both: %v", err)
		}
		want := (&model.ClientRecord{Email: "multi-both@x", CreatedAt: earlierTS, SubID: "sub-both"}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, nodeA.Id, "multi-both@x", want, "")
	})

	t.Run("exact_confirmed_inbound_outranks_dirty_sibling_attached_offline", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		nodeA := seedOfflineNode(t, "tier-prec-a", "guid-tier-prec-a")
		nodeB := seedOfflineNode(t, "tier-prec-b", "guid-tier-prec-b")
		cLater := model.Client{ID: uuid.NewString(), Email: "tier-prec@x", SubID: "sub-tier", Enable: true, CreatedAt: laterTS}
		cEarlier := cLater
		cEarlier.CreatedAt = earlierTS

		seedConfirmedRemoteInbound(t, nodeA.Id, 34221, []model.Client{cLater})
		ibA2 := seedConfirmedRemoteInbound(t, nodeA.Id, 34222, nil)
		seedConfirmedRemoteInbound(t, nodeB.Id, 34223, []model.Client{cEarlier})
		if _, err := (&ClientService{}).Create(&InboundService{}, &ClientCreatePayload{
			Client:     cEarlier,
			InboundIds: []int{ibA2.Id},
		}); err != nil {
			t.Fatalf("Create offline attach on ibA2: %v", err)
		}
		if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, "tier-prec@x", false); err != nil {
			t.Fatalf("DeleteByEmail tier-prec: %v", err)
		}
		wantPrimary := (&model.ClientRecord{Email: "tier-prec@x", CreatedAt: earlierTS, SubID: "sub-tier"}).ClientDeleteIdentity()
		wantFallback := (&model.ClientRecord{Email: "tier-prec@x", CreatedAt: laterTS, SubID: "sub-tier"}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, nodeA.Id, "tier-prec@x", wantPrimary, wantFallback)
	})
}

func TestNodeDeleteProvenIdentityGuardsFailClosed(t *testing.T) {
	const (
		laterTS   = int64(1750000000000)
		earlierTS = int64(1700000000000)
		olderTS   = int64(1600000000000)
	)

	t.Run("bulk_membership_recheck_chunks", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		db := database.GetDB()
		node := seedOfflineNode(t, "chunk", "guid-chunk")
		clients := makeNodeClients(sqlInChunk + 1)
		emails := make([]string, len(clients))
		for i := range clients {
			clients[i].CreatedAt = laterTS
			clients[i].SubID = fmt.Sprintf("chunk-%d", i)
			emails[i] = clients[i].Email
		}
		ib := seedConfirmedRemoteInbound(t, node.Id, 34330, clients)
		if err := db.Model(&model.ClientRecord{}).Where("email IN ?", emails).Update("created_at", earlierTS).Error; err != nil {
			t.Fatal(err)
		}
		var rows []model.ClientRecord
		if err := db.Where("email IN ?", emails).Find(&rows).Error; err != nil {
			t.Fatal(err)
		}
		records := make(map[string]*model.ClientRecord, len(rows))
		for i := range rows {
			records[rows[i].Email] = &rows[i]
		}
		plan, err := captureNodeDeleteProvenIdentities(db, &InboundService{}, records, []int{ib.Id})
		if err != nil || plan == nil {
			t.Fatalf("missing drift proof: %v", err)
		}
		for _, n := range []int{1, 50, sqlInChunk + 1} {
			queries := countTableQueries(t, "client_inbounds", func() {
				if err := runSerializedTx(func(tx *gorm.DB) error {
					verified, err := plan.verifyBeforeMutation(tx, node.Id, ib.Id, emails[:n])
					if err == nil && len(verified) != n {
						return fmt.Errorf("verified %d of %d", len(verified), n)
					}
					return err
				}); err != nil {
					t.Fatal(err)
				}
			})
			if want := (n + sqlInChunk - 1) / sqlInChunk; queries != want {
				t.Errorf("%d clients: got %d membership reads, want %d", n, queries, want)
			}
		}
	})
	t.Run("bulk_stale_sibling_isolated_from_valid_target", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)
		db := database.GetDB()
		clients := makeNodeClients(2)
		stored := make(map[string]model.ClientRecord)
		for i := range clients {
			clients[i].SubID = fmt.Sprintf("sibling-%d", i)
			clients[i].CreatedAt = laterTS
			c := clients[i]
			stored[c.Email] = model.ClientRecord{Id: 101 + i, Email: c.Email, UUID: c.ID, SubID: c.SubID, CreatedAt: laterTS}
		}
		peer := startBoundDeleteStubPeer(t, stored)
		seedConfirmedRemoteInbound(t, peer.node.Id, 34331, clients)
		sibling := seedConfirmedRemoteInbound(t, peer.node.Id, 34332, clients)
		stale, valid := clients[0].Email, clients[1].Email
		emails := []string{stale, valid}
		if err := db.Model(&model.ClientRecord{}).Where("email IN ?", emails).Update("created_at", earlierTS).Error; err != nil {
			t.Fatal(err)
		}
		testHookAfterDeleteProvenCapture = func() {
			res := db.Exec("UPDATE client_inbounds SET incarnation = ? WHERE inbound_id = ? AND client_id = (SELECT id FROM clients WHERE email = ?)", "new-membership", sibling.Id, stale)
			if res.Error != nil || res.RowsAffected != 1 {
				t.Fatalf("change incarnation: %v", res.Error)
			}
		}
		t.Cleanup(func() { testHookAfterDeleteProvenCapture = nil })
		result, _, err := (&ClientService{}).BulkDelete(&InboundService{}, emails, false)
		if err != nil || result.Deleted != 1 {
			t.Fatalf("bulk result=%+v err=%v", result, err)
		}
		for _, email := range emails {
			rec := stored[email]
			fallback := ""
			if email == valid {
				fallback = rec.ClientDeleteIdentity()
			}
			rec.CreatedAt = earlierTS
			row := requirePendingDeleteIdentities(t, peer.node.Id, email, rec.ClientDeleteIdentity(), fallback)
			if row.RemoteRecord != nil || row.RemoteVersion != "" {
				t.Fatal("premature binding")
			}
		}
		if err := deliverNodeClientDeletes(t.Context(), peer.node.Id, peer.remote, nodeMoveFences{}); err != nil {
			t.Fatal(err)
		}
		if len(stored) != 1 || stored[stale].Email != stale || peer.deleteCalls.Load() != 1 {
			t.Fatal("expected only the verified target to be deleted")
		}
		var pending int64
		if err := db.Model(&model.NodePendingClientDelete{}).Where("node_id = ?", peer.node.Id).Count(&pending).Error; err != nil || pending != 0 {
			t.Fatalf("remaining tickets=%d err=%v", pending, err)
		}
	})
	t.Run("delta_requires_matching_volatile_baseline", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		peer := startBoundDeleteStubPeer(t, nil)
		ib := seedConfirmedRemoteInbound(t, peer.node.Id, 34401, makeNodeClients(1))
		different := *ib
		different.Settings = `{"clients":[]}`
		peer.remote.RecordAdoptedInbound(&different)
		for _, forget := range []bool{false, true} {
			if forget {
				peer.remote.ForgetPushedInbound(ib.Tag)
			}
			advancePushedInbound(t.Context(), peer.remote, ib.Settings, different.Settings, ib, &nodeClientBatch{generation: database.ConnectionGeneration()})
			var got model.Inbound
			if err := database.GetDB().Take(&got, ib.Id).Error; err != nil || got.NodeDeliveredFp != ib.NodeDeliveredFp {
				t.Fatalf("unproven delta advanced baseline (forgotten=%v): %v", forget, err)
			}
		}
	})
	t.Run("full_delete_does_not_ack_orphan_cleanup", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		mgr := useTestRuntimeManager(t)
		db := database.GetDB()
		c := model.Client{ID: uuid.NewString(), Email: "slow@x", SubID: "slow", CreatedAt: laterTS, Enable: true}
		stored := map[string]model.ClientRecord{c.Email: {Id: 155, Email: c.Email, UUID: c.ID, SubID: c.SubID, CreatedAt: c.CreatedAt}}
		peer := startBoundDeleteStubPeer(t, stored)
		if err := db.Model(peer.node).Update("status", "online").Error; err != nil {
			t.Fatal(err)
		}
		ib := nodeInbound(t, peer.node.Id, 34402, []model.Client{c})
		// Mixed-case Email forces the legacy parser and its orphan sweep.
		ib.Settings = strings.Replace(ib.Settings, "]", `,{"Email":"orphan@x"}]`, 1)
		if _, ok := parseFastSettingsIndex(ib.Settings); ok {
			t.Fatal("fixture did not force slow path")
		}
		fp := runtime.InboundWireFingerprint(ib, peer.node.Id)
		if err := db.Model(ib).Update("settings", ib.Settings).Error; err != nil {
			t.Fatal(err)
		}
		if err := setInboundDeliveredFingerprintTx(db, ib.Id, peer.node.Id, fp); err != nil {
			t.Fatal(err)
		}
		remote, err := mgr.RemoteFor(peer.node)
		if err != nil {
			t.Fatal(err)
		}
		remote.RecordAdoptedInbound(ib)
		if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, c.Email, false); err != nil {
			t.Fatal(err)
		}
		var got model.Inbound
		if err := db.Take(&got, ib.Id).Error; err != nil {
			t.Fatal(err)
		}
		if peer.deleteCalls.Load() != 1 || len(stored) != 0 || strings.Contains(got.Settings, "orphan@x") {
			t.Fatal("expected acknowledged delete and local orphan removal")
		}
		if got.NodeDeliveredFp != fp {
			t.Fatal("target-only delete certified orphan cleanup")
		}
		if err := (&InboundService{}).ReconcileNode(t.Context(), remote, peer.node); err != nil {
			t.Fatal(err)
		}
		select {
		case settings := <-peer.appliedSettings:
			if !strings.Contains(settings, `"clients":[]`) {
				t.Fatalf("unexpected full reconcile settings: %s", settings)
			}
		default:
			t.Fatal("orphan removal never delivered")
		}
		if err := db.Take(&got, ib.Id).Error; err != nil || got.NodeDeliveredFp == fp || got.NodeDeliveredFp == "" {
			t.Fatalf("missing full reconcile baseline: %v", err)
		}
	})
	t.Run("strict_settings_proof", func(t *testing.T) {
		const client = `{"email":"a\u0040x","subId":"s","created_at":123}`
		const raw = `{"clients":[{"email":"other","legacy":true},` + client + `]}`
		stale, ok := parseFastSettingsIndex(strings.Replace(raw, "123", "456", 1))
		if !ok {
			t.Fatal("bad fixture")
		}
		entries, ok := extractSettingsEntriesForInbound(raw, stale, []string{"a@x"})
		if !ok || len(entries["a@x"]) != 1 || entries["a@x"][0].CreatedAt != 123 {
			t.Fatal("escaped identity or stale index")
		}
		for _, bad := range []string{
			raw + "garbage", raw[:len(raw)-1] + `,"clients":[]}`, raw[:len(raw)-1] + `,"Clients":[]}`,
			strings.Replace(raw, "123", `123,"created_at":456`, 1),
			strings.Replace(raw, "123", `123,"subId":"other"`, 1),
			strings.Replace(raw, "123", `123,"Email":"other"`, 1),
			strings.Replace(raw, "legacy", "email", 1),
			strings.Replace(raw, "other", "a@x", 1),
		} {
			if got, valid := extractSettingsEntriesForInbound(bad, stale, []string{"a@x"}); valid && len(got["a@x"]) != 0 {
				t.Errorf("ambiguous settings admitted: %s", bad)
			}
		}
	})
	// HIGH 1 regressions: non-matching FP, build error, and sequential single deletes on same offline inbound fail closed.
	t.Run("non_exact_baseline_never_proves_target_delivery", func(t *testing.T) {
		t.Run("confirmed_without_target_then_unsent_attach_protects_distinct_receiver_record", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			uid := uuid.NewString()
			peerAStored := map[string]model.ClientRecord{
				"unsent-target@x": {Id: 140, Email: "unsent-target@x", CreatedAt: laterTS, SubID: "sub-unsent", UUID: uuid.NewString()},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "unsent-b", "guid-unsent-b")

			// Baseline confirmed on ibA WITHOUT target; then target attached offline (non-matching FP).
			ibA := seedConfirmedRemoteInbound(t, peerA.node.Id, 34251, []model.Client{
				{ID: uuid.NewString(), Email: "bystander@x", SubID: "sub-bystander", Enable: true, CreatedAt: laterTS},
			})
			cLater := model.Client{ID: uid, Email: "unsent-target@x", SubID: "sub-unsent", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			if _, err := (&ClientService{}).Create(&InboundService{}, &ClientCreatePayload{
				Client:     cLater,
				InboundIds: []int{ibA.Id},
			}); err != nil {
				t.Fatalf("Create unsent attach: %v", err)
			}
			seedConfirmedRemoteInbound(t, nodeB.Id, 34252, []model.Client{cEarlier})

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false); err != nil {
				t.Fatalf("DeleteByEmail: %v", err)
			}
			wantPrimary := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: cLater.SubID}).ClientDeleteIdentity()
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, "")

			if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err == nil {
				t.Fatal("expected receiver_identity_mismatch quarantine for unconfirmed projection")
			}
			row := requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, "")
			if row.RecoveryState != "receiver_identity_mismatch" {
				t.Fatalf("recovery_state = %q, want receiver_identity_mismatch", row.RecoveryState)
			}
			if got := peerA.bindCalls.Load(); got != 1 {
				t.Fatalf("bindCalls = %d, want 1 (primary only)", got)
			}
			if got := peerA.deleteCalls.Load(); got != 0 {
				t.Fatalf("deleteCalls = %d, want 0", got)
			}
			if _, kept := peerAStored[cLater.Email]; !kept {
				t.Fatal("distinct receiver record was deleted despite unconfirmed baseline")
			}
		})

		t.Run("mismatching_fp_and_failed_build_yield_no_fallback", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			peerAStored := map[string]model.ClientRecord{
				"bad-fp@x":    {Id: 141, Email: "bad-fp@x", CreatedAt: laterTS, SubID: "sub-badfp", UUID: uuid.NewString()},
				"bad-build@x": {Id: 142, Email: "bad-build@x", CreatedAt: laterTS, SubID: "sub-badbld", UUID: uuid.NewString()},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "bad-b", "guid-bad-b")

			cFP := model.Client{ID: peerAStored["bad-fp@x"].UUID, Email: "bad-fp@x", SubID: "sub-badfp", Enable: true, CreatedAt: laterTS}
			cFPEarlier := cFP
			cFPEarlier.CreatedAt = earlierTS
			ibFP := seedConfirmedRemoteInbound(t, peerA.node.Id, 34253, []model.Client{cFP})
			if err := setInboundDeliveredFingerprintTx(database.GetDB(), ibFP.Id, peerA.node.Id, strings.Repeat("0", 64)); err != nil {
				t.Fatal(err)
			}
			seedConfirmedRemoteInbound(t, nodeB.Id, 34254, []model.Client{cFPEarlier})

			cBld := model.Client{ID: peerAStored["bad-build@x"].UUID, Email: "bad-build@x", SubID: "sub-badbld", Enable: true, CreatedAt: laterTS}
			cBldEarlier := cBld
			cBldEarlier.CreatedAt = earlierTS
			ibBld := seedConfirmedRemoteInbound(t, peerA.node.Id, 34255, []model.Client{cBld})
			// Malformed fallback child forces buildInboundForNodePush to fail.
			if err := database.GetDB().Model(&model.Inbound{}).Where("id = ?", ibBld.Id).Update("stream_settings", "{not-json").Error; err != nil {
				t.Fatal(err)
			}
			// Use a non-empty FP with broken settings JSON fallback normalization error by setting VLESS fallbacks invalid.
			if err := database.GetDB().Model(&model.Inbound{}).Where("id = ?", ibBld.Id).
				Update("settings", `{"decryption":"none","fallbacks":"bad","clients":[{"id":"`+cBld.ID+`","email":"bad-build@x","subId":"sub-badbld","enable":true,"created_at":1750000000000}]}`).Error; err != nil {
				t.Fatal(err)
			}
			seedConfirmedRemoteInbound(t, nodeB.Id, 34256, []model.Client{cBldEarlier})

			for _, c := range []model.Client{cFP, cBld} {
				if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, c.Email, false); err != nil {
					t.Fatalf("DeleteByEmail %s: %v", c.Email, err)
				}
				wantPrimary := (&model.ClientRecord{Email: c.Email, CreatedAt: earlierTS, SubID: c.SubID}).ClientDeleteIdentity()
				requirePendingDeleteIdentities(t, peerA.node.Id, c.Email, wantPrimary, "")
			}
			if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err == nil {
				t.Fatal("expected quarantine for mismatching FP and failed build")
			}
			if got := peerA.deleteCalls.Load(); got != 0 {
				t.Fatalf("deleteCalls = %d, want 0", got)
			}
			if len(peerAStored) != 2 {
				t.Fatalf("receiver records modified: %v", peerAStored)
			}
		})

		t.Run("sequential_offline_single_deletes_on_same_inbound_fail_closed_after_first_mutation", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			peerAStored := map[string]model.ClientRecord{
				"seq-1@x": {Id: 143, Email: "seq-1@x", CreatedAt: laterTS, SubID: "sub-seq1", UUID: uuid.NewString()},
				"seq-2@x": {Id: 144, Email: "seq-2@x", CreatedAt: laterTS, SubID: "sub-seq2", UUID: uuid.NewString()},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "seq-b", "guid-seq-b")

			seedConfirmedRemoteInbound(t, peerA.node.Id, 34257, []model.Client{
				{ID: peerAStored["seq-1@x"].UUID, Email: "seq-1@x", SubID: "sub-seq1", Enable: true, CreatedAt: laterTS},
				{ID: peerAStored["seq-2@x"].UUID, Email: "seq-2@x", SubID: "sub-seq2", Enable: true, CreatedAt: laterTS},
			})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34258, []model.Client{
				{ID: peerAStored["seq-1@x"].UUID, Email: "seq-1@x", SubID: "sub-seq1", Enable: true, CreatedAt: earlierTS},
				{ID: peerAStored["seq-2@x"].UUID, Email: "seq-2@x", SubID: "sub-seq2", Enable: true, CreatedAt: earlierTS},
			})

			// First delete observes exact matching FP and captures proven fallback.
			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, "seq-1@x", false); err != nil {
				t.Fatalf("DeleteByEmail seq-1: %v", err)
			}
			// Second offline single delete on the now-mutated inbound has no exact FP proof -> primary only.
			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, "seq-2@x", false); err != nil {
				t.Fatalf("DeleteByEmail seq-2: %v", err)
			}

			p1 := (&model.ClientRecord{Email: "seq-1@x", CreatedAt: earlierTS, SubID: "sub-seq1"}).ClientDeleteIdentity()
			p2 := (&model.ClientRecord{Email: "seq-2@x", CreatedAt: earlierTS, SubID: "sub-seq2"}).ClientDeleteIdentity()
			seq1Rec := peerAStored["seq-1@x"]
			requirePendingDeleteIdentities(t, peerA.node.Id, "seq-1@x", p1, seq1Rec.ClientDeleteIdentity())
			requirePendingDeleteIdentities(t, peerA.node.Id, "seq-2@x", p2, "")

			if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err == nil {
				t.Fatal("expected seq-2 to quarantine while seq-1 deletes cleanly")
			}
			if _, present := peerAStored["seq-1@x"]; present {
				t.Fatal("seq-1 was not deleted despite exact proof")
			}
			if _, present := peerAStored["seq-2@x"]; !present {
				t.Fatal("seq-2 was deleted without exact baseline proof")
			}
		})
	})

	t.Run("unconfirmed_projection_and_unverified_node_guid_never_prove_delivery", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		nodeA := seedOfflineNode(t, "unconf-a", "guid-unconf-a")
		nodeNoGuid := seedOfflineNode(t, "noguid-a", "")
		nodeB := seedOfflineNode(t, "unconf-b", "guid-unconf-b")
		cLater := model.Client{ID: uuid.NewString(), Email: "unconf@x", SubID: "sub-unconf", Enable: true, CreatedAt: laterTS}
		cEarlier := cLater
		cEarlier.CreatedAt = earlierTS

		nodeInbound(t, nodeA.Id, 34301, []model.Client{cLater})
		seedConfirmedRemoteInbound(t, nodeNoGuid.Id, 34302, []model.Client{cLater})
		seedConfirmedRemoteInbound(t, nodeB.Id, 34303, []model.Client{cEarlier})

		if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, "unconf@x", false); err != nil {
			t.Fatalf("DeleteByEmail: %v", err)
		}
		wantCanonical := (&model.ClientRecord{Email: "unconf@x", CreatedAt: earlierTS, SubID: "sub-unconf"}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, nodeA.Id, "unconf@x", wantCanonical, "")
		requirePendingDeleteIdentities(t, nodeNoGuid.Id, "unconf@x", wantCanonical, "")
	})

	// HIGH 2a regressions: coherent snapshot against mid-capture heartbeat swap + concurrent mutations before first detach.
	t.Run("coherent_snapshot_and_pre_mutation_witness_revalidation", func(t *testing.T) {
		t.Run("mid_capture_heartbeat_guid_swap_never_labels_old_inbound_with_new_guid", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			nodeA := seedOfflineNode(t, "snap-swap-a", "guid-before-swap")
			nodeB := seedOfflineNode(t, "snap-swap-b", "guid-snap-b")
			cLater := model.Client{ID: uuid.NewString(), Email: "snap-swap@x", SubID: "sub-snap", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			seedConfirmedRemoteInbound(t, nodeA.Id, 34310, []model.Client{cLater})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34311, []model.Client{cEarlier})

			var swapped sync.Once
			testHookAfterCaptureInboundsRead = func() {
				swapped.Do(func() {
					_, _ = (&NodeService{}).updateHeartbeat(t.Context(), nodeA.Id, nil, false, HeartbeatPatch{
						Status: "online", Guid: "guid-after-swap", UptimeSecs: 10,
					})
				})
			}
			t.Cleanup(func() { testHookAfterCaptureInboundsRead = nil })

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false); err != nil {
				t.Fatalf("DeleteByEmail: %v", err)
			}
			wantCanonical := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: cLater.SubID}).ClientDeleteIdentity()
			requirePendingDeleteIdentities(t, nodeA.Id, cLater.Email, wantCanonical, "")
		})

		for _, tc := range []struct {
			name   string
			mutate func(t *testing.T, nodeA, nodeB *model.Node, ibA *model.Inbound, email string)
		}{
			{
				name: "concurrent_heartbeat_guid_swap",
				mutate: func(t *testing.T, nodeA, _ *model.Node, _ *model.Inbound, _ string) {
					if _, err := (&NodeService{}).updateHeartbeat(t.Context(), nodeA.Id, nil, false, HeartbeatPatch{
						Status: "online", Guid: "guid-swapped-after-capture", UptimeSecs: 5,
					}); err != nil {
						t.Fatalf("updateHeartbeat: %v", err)
					}
				},
			},
			{
				name: "concurrent_same_guid_endpoint_edit_preserves_delivered_fp",
				mutate: func(t *testing.T, nodeA, _ *model.Node, ibA *model.Inbound, _ string) {
					edited := *nodeA
					edited.Port = 2099
					if err := (&NodeService{}).Update(nodeA.Id, &edited); err != nil {
						t.Fatalf("NodeService.Update port: %v", err)
					}
					var fp string
					if err := database.GetDB().Table("inbounds").Select("node_delivered_fp").Where("id = ?", ibA.Id).Scan(&fp).Error; err != nil {
						t.Fatal(err)
					}
					if fp != ibA.NodeDeliveredFp {
						t.Fatalf("same-GUID endpoint edit cleared node_delivered_fp: got %q want %q", fp, ibA.NodeDeliveredFp)
					}
				},
			},
			{
				name: "concurrent_baseline_clear",
				mutate: func(t *testing.T, nodeA, _ *model.Node, _ *model.Inbound, _ string) {
					if err := clearNodeDeliveredFingerprintsTx(database.GetDB(), nodeA.Id); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "concurrent_move_fence_on_witness_inbound",
				mutate: func(t *testing.T, nodeA, nodeB *model.Node, ibA *model.Inbound, _ string) {
					job, err := inboundmove.Reserve(t.Context(), database.GetDB(), inboundmove.Plan{
						OperationID: "33333333-3333-4333-8333-333333337856", InboundID: ibA.Id,
						SourceNodeID: nodeA.Id, DestinationNodeID: nodeB.Id, SnapshotDigest: strings.Repeat("c", 64),
					})
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						_ = inboundmove.CancelBeforeExecution(t.Context(), database.GetDB(), job.OperationID, job.Epoch)
					})
				},
			},
			{
				name: "concurrent_detach_readd_changes_membership_incarnation",
				mutate: func(t *testing.T, _, _ *model.Node, ibA *model.Inbound, email string) {
					var rec model.ClientRecord
					if err := database.GetDB().Where("email = ?", email).Take(&rec).Error; err != nil {
						t.Fatal(err)
					}
					if err := database.GetDB().Exec(
						"UPDATE client_inbounds SET incarnation = ? WHERE client_id = ? AND inbound_id = ?",
						"incarnation-readded-concurrently", rec.Id, ibA.Id,
					).Error; err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "concurrent_canonical_change",
				mutate: func(t *testing.T, _, _ *model.Node, _ *model.Inbound, email string) {
					if err := database.GetDB().Model(&model.ClientRecord{}).Where("email = ?", email).Update("sub_id", "sub-changed").Error; err != nil {
						t.Fatal(err)
					}
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				setupClientNodeOrderDB(t)
				useTestRuntimeManager(t)

				nodeA := seedOfflineNode(t, "conc-a", "guid-conc-a")
				nodeB := seedOfflineNode(t, "conc-b", "guid-conc-b")
				cLater := model.Client{ID: uuid.NewString(), Email: "conc@x", SubID: "sub-conc", Enable: true, CreatedAt: laterTS}
				cEarlier := cLater
				cEarlier.CreatedAt = earlierTS
				ibA := seedConfirmedRemoteInbound(t, nodeA.Id, 34321, []model.Client{cLater})
				// Unfenced sibling on nodeA ensures a pending delete is still queued when ibA is move-fenced.
				nodeInbound(t, nodeA.Id, 34322, []model.Client{cEarlier})
				seedConfirmedRemoteInbound(t, nodeB.Id, 34323, []model.Client{cEarlier})

				var once sync.Once
				testHookAfterDeleteProvenCapture = func() {
					once.Do(func() { tc.mutate(t, nodeA, nodeB, ibA, cLater.Email) })
				}
				t.Cleanup(func() { testHookAfterDeleteProvenCapture = nil })

				_, _ = (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false)
				var rec model.ClientRecord
				wantSub := cLater.SubID
				if tc.name == "concurrent_canonical_change" {
					wantSub = "sub-changed"
				}
				_ = rec
				wantCanonical := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: wantSub}).ClientDeleteIdentity()
				requirePendingDeleteIdentities(t, nodeA.Id, cLater.Email, wantCanonical, "")
			})
		}

		t.Run("db_generation_bump_invalidates_captured_proof", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			nodeA := seedOfflineNode(t, "gen-a", "guid-gen-a")
			nodeB := seedOfflineNode(t, "gen-b", "guid-gen-b")
			cLater := model.Client{ID: uuid.NewString(), Email: "gen-bump@x", SubID: "sub-gen", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			ibA := seedConfirmedRemoteInbound(t, nodeA.Id, 34325, []model.Client{cLater})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34326, []model.Client{cEarlier})

			rec, err := (&ClientService{}).GetRecordByEmail(nil, cLater.Email)
			if err != nil {
				t.Fatal(err)
			}
			plan, err := captureNodeDeleteProvenIdentities(database.GetDB(), &InboundService{}, map[string]*model.ClientRecord{rec.Email: rec}, []int{ibA.Id})
			if err != nil || plan == nil {
				t.Fatalf("captureNodeDeleteProvenIdentities: plan=%v err=%v", plan, err)
			}
			// Simulate a DB generation advance (restore/reopen) before mutation.
			key := nodeDeleteIdentityKey{nodeID: nodeA.Id, email: rec.Email}
			entry := plan.entries[key]
			entry.dbGeneration--
			plan.entries[key] = entry

			verified, err := plan.verifyBeforeMutation(database.GetDB(), nodeA.Id, ibA.Id, []string{rec.Email})
			if err != nil {
				t.Fatalf("verifyBeforeMutation: %v", err)
			}
			if len(verified) != 0 {
				t.Fatalf("stale dbGeneration produced verified fallback: %+v", verified)
			}
		})
	})

	// HIGH 2b regressions: queued fallback invalidated on endpoint edit, GUID swap, live peer swap, node reuse, and downgrade/re-upgrade.
	t.Run("queued_scoped_fallback_lifecycle_and_downgrade_safety", func(t *testing.T) {
		for _, scenario := range []string{"restart", "lost_reply", "endpoint", "live_guid", "requeue"} {
			t.Run("bound_"+scenario, func(t *testing.T) {
				setupClientNodeOrderDB(t)
				db := database.GetDB()
				rec := model.ClientRecord{Id: 156, Email: "retry@x", CreatedAt: laterTS, SubID: "sub", UUID: uuid.NewString()}
				stored := map[string]model.ClientRecord{rec.Email: rec}
				peer := startBoundDeleteStubPeer(t, stored)
				primary := rec
				primary.CreatedAt = earlierTS
				row := model.NodePendingClientDelete{NodeId: peer.node.Id, Email: rec.Email, Generation: uuid.NewString(), Identity: primary.ClientDeleteIdentity(), QueuedAt: 1}
				row.FallbackIdentity = formatScopedDeleteFallback(rec.ClientDeleteIdentity(), peer.node, row.Generation, row.Identity)
				if err := db.Create(&row).Error; err != nil {
					t.Fatal(err)
				}
				peer.pendingOnce.Store(scenario != "lost_reply")
				peer.loseReply.Store(scenario == "lost_reply")
				result, _, err := applyNodeClientDelete(t.Context(), peer.remote, row)
				if peer.bindCalls.Load() != 2 || peer.deleteCalls.Load() != 1 || (scenario == "lost_reply" && err == nil) || (scenario != "lost_reply" && (err != nil || !result.DownstreamPending)) {
					t.Fatalf("first delivery: %+v %v", result, err)
				}
				load := func() model.NodePendingClientDelete {
					var got model.NodePendingClientDelete
					if err := db.Where("node_id = ? AND email = ?", row.NodeId, row.Email).Take(&got).Error; err != nil {
						t.Fatal(err)
					}
					return got
				}
				bound := load()
				if bound.RemoteRecord == nil || *bound.RemoteRecord != rec.Id || bound.RemoteVersion != rec.ClientDeleteVersion() {
					t.Fatal("lost receiver binding")
				}
				if bound.Identity != row.Identity || bound.FallbackIdentity == "" {
					t.Error("lost canonical identity or selected scope")
				}
				destination := peer
				switch scenario {
				case "endpoint":
					destination = startBoundDeleteStubPeer(t, map[string]model.ClientRecord{rec.Email: rec})
					destination.setLiveGuid(peer.node.Guid)
					edited := *peer.node
					edited.Port = destination.node.Port
					if err := (&NodeService{}).Update(row.NodeId, &edited); err != nil {
						t.Fatal(err)
					}
				case "live_guid":
					peer.setLiveGuid("replacement")
				case "requeue":
					peer.guidMu.Lock()
					peer.onStatus = func() {
						if err := sameNodeClientDelete(db, row).Update("generation", "new-ticket").Error; err != nil {
							t.Error(err)
						}
					}
					peer.guidMu.Unlock()
				}
				n, err := loadNodeEnrollmentRow(db, row.NodeId)
				if err != nil {
					t.Fatal(err)
				}
				calls := destination.deleteCalls.Load()
				_, _, err = applyNodeClientDelete(t.Context(), runtime.NewRemote(&n, nil), bound)
				if peer.bindCalls.Load() != 2 || destination != peer && destination.bindCalls.Load() != 0 {
					t.Fatal("bound retry rebound")
				}
				if scenario == "restart" || scenario == "lost_reply" {
					var count int64
					if err != nil || sameNodeClientDelete(db, row).Count(&count).Error != nil || count != 0 || len(stored) != 0 || peer.deleteCalls.Load() != 2 {
						t.Fatalf("retry failed: %v", err)
					}
					return
				}
				if destination.deleteCalls.Load() != calls {
					t.Fatal("destructive retry reached wrong peer or generation")
				}
				retained := load()
				if scenario == "requeue" {
					if retained.Generation != "new-ticket" || retained.RecoveryState != "" {
						t.Fatal("superseded attempt modified new generation")
					}
					return
				}
				if err == nil || retained.RecoveryState != "receiver_identity_mismatch" || retained.FallbackIdentity != bound.FallbackIdentity || retained.RemoteRecord == nil || *retained.RemoteRecord != rec.Id || retained.RemoteVersion != rec.ClientDeleteVersion() {
					t.Fatal("quarantine lost bound evidence")
				}
			})
		}
		t.Run("endpoint_edit_clears_fallback_keeps_delivered_fp_and_canonical_ticket", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			uid := uuid.NewString()
			peerAStored := map[string]model.ClientRecord{
				"repoint@x": {Id: 150, Email: "repoint@x", CreatedAt: laterTS, SubID: "sub-repoint", UUID: uid},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "repoint-b", "guid-repoint-b")

			cLater := model.Client{ID: uid, Email: "repoint@x", SubID: "sub-repoint", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			ibA := seedConfirmedRemoteInbound(t, peerA.node.Id, 34331, []model.Client{cLater})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34332, []model.Client{cEarlier})

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false); err != nil {
				t.Fatalf("DeleteByEmail: %v", err)
			}
			wantPrimary := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: cLater.SubID}).ClientDeleteIdentity()
			peerStoredRec := peerAStored[cLater.Email]
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, peerStoredRec.ClientDeleteIdentity())

			// Repoint node to a replacement stub server on another port (same saved GUID until heartbeat).
			replacementStored := map[string]model.ClientRecord{
				"repoint@x": {Id: 999, Email: "repoint@x", CreatedAt: laterTS, SubID: "sub-repoint", UUID: uuid.NewString()},
			}
			replacementPeer := startBoundDeleteStubPeer(t, replacementStored)
			edited := *peerA.node
			edited.Port = replacementPeer.node.Port
			if err := (&NodeService{}).Update(peerA.node.Id, &edited); err != nil {
				t.Fatalf("NodeService.Update port: %v", err)
			}

			// Delivered FP on inbounds MUST remain intact (#7764), while queued fallback MUST be cleared.
			var fp string
			if err := database.GetDB().Table("inbounds").Select("node_delivered_fp").Where("id = ?", ibA.Id).Scan(&fp).Error; err != nil {
				t.Fatal(err)
			}
			if fp != ibA.NodeDeliveredFp {
				t.Fatalf("address/port edit cleared node_delivered_fp: got %q want %q", fp, ibA.NodeDeliveredFp)
			}
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, "")
			var dirty bool
			if err := database.GetDB().Model(&model.Node{}).Where("id = ?", peerA.node.Id).Pluck("config_dirty", &dirty).Error; err != nil || !dirty {
				t.Fatalf("config_dirty = (%t, %v), want (true, nil)", dirty, err)
			}

			reloaded, err := loadNodeEnrollmentRow(database.GetDB(), peerA.node.Id)
			if err != nil {
				t.Fatal(err)
			}
			if err := deliverNodeClientDeletes(t.Context(), reloaded.Id, runtime.NewRemote(&reloaded, nil), nodeMoveFences{}); err == nil {
				t.Fatal("expected primary mismatch quarantine on repointed peer")
			}
			if got := replacementPeer.bindCalls.Load(); got != 1 {
				t.Fatalf("repointed peer bindCalls = %d, want 1 (primary only)", got)
			}
			if got := replacementPeer.deleteCalls.Load(); got != 0 {
				t.Fatalf("repointed peer deleteCalls = %d, want 0", got)
			}
			if _, kept := replacementStored[cLater.Email]; !kept {
				t.Fatal("independent replacement peer client was deleted after endpoint repoint")
			}
		})

		t.Run("heartbeat_guid_swap_clears_queued_fallback_and_protects_swapped_peer", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			uid := uuid.NewString()
			peerAStored := map[string]model.ClientRecord{
				"guidswap@x": {Id: 151, Email: "guidswap@x", CreatedAt: laterTS, SubID: "sub-guidswap", UUID: uid},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "guidswap-b", "guid-guidswap-b")

			cLater := model.Client{ID: uid, Email: "guidswap@x", SubID: "sub-guidswap", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			seedConfirmedRemoteInbound(t, peerA.node.Id, 34333, []model.Client{cLater})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34334, []model.Client{cEarlier})

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false); err != nil {
				t.Fatalf("DeleteByEmail: %v", err)
			}
			wantPrimary := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: cLater.SubID}).ClientDeleteIdentity()
			peerStoredRec := peerAStored[cLater.Email]
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, peerStoredRec.ClientDeleteIdentity())

			peerA.setLiveGuid("guid-swapped-peer")
			if _, err := (&NodeService{}).updateHeartbeat(t.Context(), peerA.node.Id, nil, false, HeartbeatPatch{
				Status: "online", Guid: "guid-swapped-peer", UptimeSecs: 10,
			}); err != nil {
				t.Fatalf("updateHeartbeat: %v", err)
			}
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, "")

			reloaded, err := loadNodeEnrollmentRow(database.GetDB(), peerA.node.Id)
			if err != nil {
				t.Fatal(err)
			}
			if err := deliverNodeClientDeletes(t.Context(), reloaded.Id, runtime.NewRemote(&reloaded, nil), nodeMoveFences{}); err == nil {
				t.Fatal("expected primary mismatch quarantine after GUID swap")
			}
			if got := peerA.bindCalls.Load(); got != 1 || peerA.deleteCalls.Load() != 0 {
				t.Fatalf("swapped peer calls bind=%d del=%d, want 1/0", peerA.bindCalls.Load(), peerA.deleteCalls.Load())
			}
			if _, kept := peerAStored[cLater.Email]; !kept {
				t.Fatal("swapped peer client was deleted")
			}
		})

		t.Run("live_peer_guid_swap_before_heartbeat_refuses_second_bind_and_clears_fallback", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			uid := uuid.NewString()
			peerAStored := map[string]model.ClientRecord{
				"liveswap@x": {Id: 152, Email: "liveswap@x", CreatedAt: laterTS, SubID: "sub-liveswap", UUID: uid},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "liveswap-b", "guid-liveswap-b")

			cLater := model.Client{ID: uid, Email: "liveswap@x", SubID: "sub-liveswap", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			seedConfirmedRemoteInbound(t, peerA.node.Id, 34335, []model.Client{cLater})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34336, []model.Client{cEarlier})

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false); err != nil {
				t.Fatalf("DeleteByEmail: %v", err)
			}
			wantPrimary := (&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: cLater.SubID}).ClientDeleteIdentity()
			peerStoredRec := peerAStored[cLater.Email]
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, peerStoredRec.ClientDeleteIdentity())

			// Swap the physical server behind the exact same host:port BEFORE any heartbeat runs.
			peerA.setLiveGuid("guid-unexpected-different-server")
			if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err == nil {
				t.Fatal("expected live GUID mismatch to fail closed before second BindClientDelete")
			}
			if got := peerA.bindCalls.Load(); got != 1 || peerA.deleteCalls.Load() != 0 {
				t.Fatalf("unexpected calls on swapped live server: bind=%d del=%d, want 1/0", peerA.bindCalls.Load(), peerA.deleteCalls.Load())
			}
			if _, kept := peerAStored[cLater.Email]; !kept {
				t.Fatal("independent server client was deleted despite live panelGuid mismatch")
			}
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, wantPrimary, "")
		})

		t.Run("same_receiver_restart_still_deletes_while_independent_replacement_stays_untouched", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			uid := uuid.NewString()
			peerAStored := map[string]model.ClientRecord{
				"restart-ok@x": {Id: 153, Email: "restart-ok@x", CreatedAt: laterTS, SubID: "sub-rst", UUID: uid},
				"third-repl@x": {Id: 154, Email: "third-repl@x", CreatedAt: laterTS + 999, SubID: "sub-other", UUID: uuid.NewString()},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "rst-b", "guid-rst-b")

			cOk := model.Client{ID: uid, Email: "restart-ok@x", SubID: "sub-rst", Enable: true, CreatedAt: laterTS}
			cOkEarly := cOk
			cOkEarly.CreatedAt = earlierTS
			cRepl := model.Client{ID: uuid.NewString(), Email: "third-repl@x", SubID: "sub-repl", Enable: true, CreatedAt: laterTS}
			cReplEarly := cRepl
			cReplEarly.CreatedAt = earlierTS

			seedConfirmedRemoteInbound(t, peerA.node.Id, 34337, []model.Client{cOk})
			seedConfirmedRemoteInbound(t, peerA.node.Id, 34338, []model.Client{cRepl})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34339, []model.Client{cOkEarly, cReplEarly})

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cOk.Email, false); err != nil {
				t.Fatalf("DeleteByEmail ok: %v", err)
			}
			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cRepl.Email, false); err != nil {
				t.Fatalf("DeleteByEmail repl: %v", err)
			}

			// Simulate receiver + master remote restart (fresh Remote with same enrolled node & panelGuid).
			reloaded, err := loadNodeEnrollmentRow(database.GetDB(), peerA.node.Id)
			if err != nil {
				t.Fatal(err)
			}
			freshRemote := runtime.NewRemote(&reloaded, nil)
			if err := deliverNodeClientDeletes(t.Context(), reloaded.Id, freshRemote, nodeMoveFences{}); err == nil {
				t.Fatal("expected third-repl to quarantine while restart-ok deletes cleanly")
			}
			if _, stillThere := peerAStored[cOk.Email]; stillThere {
				t.Fatal("restart-ok was not deleted across receiver restart")
			}
			if _, stillThere := peerAStored[cRepl.Email]; !stillThere {
				t.Fatal("independent third replacement on receiver was deleted")
			}
		})

		t.Run("downgrade_old_upsert_and_reupgrade_ignore_stale_fallback", func(t *testing.T) {
			setupClientNodeOrderDB(t)
			useTestRuntimeManager(t)

			uid := uuid.NewString()
			peerAStored := map[string]model.ClientRecord{
				"downgrade@x": {Id: 155, Email: "downgrade@x", CreatedAt: laterTS, SubID: "sub-dg", UUID: uid},
			}
			peerA := startBoundDeleteStubPeer(t, peerAStored)
			nodeB := seedOfflineNode(t, "dg-b", "guid-dg-b")

			cLater := model.Client{ID: uid, Email: "downgrade@x", SubID: "sub-dg", Enable: true, CreatedAt: laterTS}
			cEarlier := cLater
			cEarlier.CreatedAt = earlierTS
			seedConfirmedRemoteInbound(t, peerA.node.Id, 34340, []model.Client{cLater})
			seedConfirmedRemoteInbound(t, nodeB.Id, 34341, []model.Client{cEarlier})

			if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, cLater.Email, false); err != nil {
				t.Fatalf("DeleteByEmail: %v", err)
			}
			dgRec := peerAStored[cLater.Email]
			oldRow := requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email,
				(&model.ClientRecord{Email: cLater.Email, CreatedAt: earlierTS, SubID: cLater.SubID}).ClientDeleteIdentity(),
				dgRec.ClientDeleteIdentity())

			// Simulate a downgraded master binary executing the pre-PR ON CONFLICT upsert
			// that overwrites generation/identity without touching fallback_identity.
			newPrimary := (&model.ClientRecord{Email: cLater.Email, CreatedAt: laterTS + 5000, SubID: "sub-new-incarnation"}).ClientDeleteIdentity()
			if err := database.GetDB().Exec(`
				INSERT INTO node_pending_client_deletes
					(node_id, email, client_id, generation, last_attempt_at, identity, remote_record, remote_version, queued_at, recovery_state)
				VALUES (?, ?, ?, ?, 0, ?, NULL, '', ?, '')
				ON CONFLICT (node_id, email) DO UPDATE SET
					client_id = excluded.client_id,
					generation = excluded.generation,
					last_attempt_at = excluded.last_attempt_at,
					identity = excluded.identity,
					remote_record = excluded.remote_record,
					remote_version = excluded.remote_version,
					queued_at = excluded.queued_at,
					recovery_state = excluded.recovery_state`,
				peerA.node.Id, cLater.Email, oldRow.ClientId+10, "downgraded-gen-2", newPrimary, oldRow.QueuedAt+1000,
			).Error; err != nil {
				t.Fatalf("simulate old binary upsert: %v", err)
			}

			// Confirm the old scoped fallback_identity remained on the row after downgrade upsert.
			var afterDowngrade model.NodePendingClientDelete
			if err := database.GetDB().Where("node_id = ? AND email = ?", peerA.node.Id, cLater.Email).Take(&afterDowngrade).Error; err != nil {
				t.Fatal(err)
			}
			if afterDowngrade.FallbackIdentity != oldRow.FallbackIdentity || afterDowngrade.Generation != "downgraded-gen-2" {
				t.Fatalf("unexpected downgraded row: %+v", afterDowngrade)
			}

			// Re-upgraded master delivers: old-ticket fallback MUST be ignored and cleared,
			// leaving receiver record untouched even though it matches the old fallback digest!
			reloaded, err := loadNodeEnrollmentRow(database.GetDB(), peerA.node.Id)
			if err != nil {
				t.Fatal(err)
			}
			if err := deliverNodeClientDeletes(t.Context(), reloaded.Id, runtime.NewRemote(&reloaded, nil), nodeMoveFences{}); err == nil {
				t.Fatal("expected primary mismatch quarantine after downgrade/re-upgrade")
			}
			if got := peerA.bindCalls.Load(); got != 1 || peerA.deleteCalls.Load() != 0 {
				t.Fatalf("downgraded ticket used stale fallback: bind=%d del=%d, want 1/0", peerA.bindCalls.Load(), peerA.deleteCalls.Load())
			}
			if _, kept := peerAStored[cLater.Email]; !kept {
				t.Fatal("stale fallback from pre-downgrade ticket deleted receiver client")
			}
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, newPrimary, "")

			// Bare/unscoped 64-hex fallback value is also rejected and cleared.
			if err := database.GetDB().Model(&model.NodePendingClientDelete{}).
				Where("node_id = ? AND email = ?", peerA.node.Id, cLater.Email).
				Updates(map[string]any{"fallback_identity": dgRec.ClientDeleteIdentity(), "last_attempt_at": 0, "recovery_state": ""}).Error; err != nil {
				t.Fatal(err)
			}
			if err := deliverNodeClientDeletes(t.Context(), reloaded.Id, runtime.NewRemote(&reloaded, nil), nodeMoveFences{}); err == nil {
				t.Fatal("expected unscoped bare fallback to be rejected")
			}
			if _, kept := peerAStored[cLater.Email]; !kept {
				t.Fatal("bare unscoped fallback deleted receiver client")
			}
			requirePendingDeleteIdentities(t, peerA.node.Id, cLater.Email, newPrimary, "")
		})
	})

	t.Run("requeue_without_verified_proof_clears_previous_fallback", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		nodeA := seedOfflineNode(t, "requeue-clear-a", "guid-requeue-clear-a")
		c := model.Client{ID: uuid.NewString(), Email: "requeue-clear@x", SubID: "sub-rq", Enable: true, CreatedAt: earlierTS}
		seedConfirmedRemoteInbound(t, nodeA.Id, 34342, []model.Client{c})
		rec, err := (&ClientService{}).GetRecordByEmail(nil, c.Email)
		if err != nil {
			t.Fatal(err)
		}
		provenID := (&model.ClientRecord{Email: c.Email, CreatedAt: laterTS, SubID: c.SubID}).ClientDeleteIdentity()
		wantCanonical := rec.ClientDeleteIdentity()

		if _, err := queueNodeClientDeletes(database.GetDB(), &nodeA.Id, []string{c.Email}, nodeDeleteVerifiedMap{
			c.Email: {node: *nodeA, identity: provenID},
		}); err != nil {
			t.Fatalf("seed fallback: %v", err)
		}
		requirePendingDeleteIdentities(t, nodeA.Id, c.Email, wantCanonical, provenID)

		if _, err := queueNodeClientDeletes(database.GetDB(), &nodeA.Id, []string{c.Email}); err != nil {
			t.Fatalf("requeue without fallback: %v", err)
		}
		requirePendingDeleteIdentities(t, nodeA.Id, c.Email, wantCanonical, "")
	})

	t.Run("lower_than_canonical_inbound_timestamp_and_independent_older_receiver_stay_protected", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		uid := uuid.NewString()
		peerAStored := map[string]model.ClientRecord{
			"corrupt@x": {Id: 130, Email: "corrupt@x", CreatedAt: olderTS, SubID: "sub-corrupt", UUID: uid},
		}
		peerA := startBoundDeleteStubPeer(t, peerAStored)
		c := model.Client{ID: uid, Email: "corrupt@x", SubID: "sub-corrupt", Enable: true, CreatedAt: earlierTS}
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34345, []model.Client{c})
		if err := database.GetDB().Model(&model.ClientRecord{}).Where("email = ?", c.Email).Update("created_at", laterTS).Error; err != nil {
			t.Fatal(err)
		}
		if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, c.Email, false); err != nil {
			t.Fatalf("DeleteByEmail: %v", err)
		}
		wantCanonical := (&model.ClientRecord{Email: c.Email, CreatedAt: laterTS, SubID: c.SubID}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, peerA.node.Id, c.Email, wantCanonical, "")

		if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err == nil {
			t.Fatal("expected receiver_identity_mismatch on independent older receiver record")
		}
		if _, kept := peerAStored[c.Email]; !kept {
			t.Fatal("independent older receiver record was deleted")
		}
	})
}

func TestNodeDeleteSubIDEditScopeAndOfflineBoundary(t *testing.T) {
	const ts = int64(1750000000000)

	t.Run("single_inbound_subid_edit_deletes_both_unmodified_and_detached_updated_peer", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			receiverSub string
			detachX     bool
			wantBinds   int32
		}{
			{"other_node_edited_peer_a_kept_old_subid", "sub-v1", false, 2},
			{"same_node_x_edited_and_detached_peer_a_holds_new_subid", "sub-v2", true, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				setupClientNodeOrderDB(t)
				useTestRuntimeManager(t)

				uid := uuid.NewString()
				peerAStored := map[string]model.ClientRecord{
					"sub-single@x": {Id: 201, Email: "sub-single@x", CreatedAt: ts, SubID: tc.receiverSub, UUID: uid},
				}
				peerA := startBoundDeleteStubPeer(t, peerAStored)
				nodeB := seedOfflineNode(t, "sub-single-b", "guid-sub-single-b")

				c := model.Client{ID: uid, Email: "sub-single@x", SubID: "sub-v1", Enable: true, CreatedAt: ts}
				seedConfirmedRemoteInbound(t, peerA.node.Id, 34401, []model.Client{c})
				var editTarget *model.Inbound
				if tc.detachX {
					editTarget = seedConfirmedRemoteInbound(t, peerA.node.Id, 34402, []model.Client{c})
				} else {
					editTarget = seedConfirmedRemoteInbound(t, nodeB.Id, 34402, []model.Client{c})
				}

				cs := &ClientService{}
				is := &InboundService{}
				edited := c
				edited.SubID = "sub-v2"
				if _, err := cs.UpdateInboundClient(is, &model.Inbound{Id: editTarget.Id, Settings: clientsSettings(t, []model.Client{edited})}, c.Email); err != nil {
					t.Fatalf("UpdateInboundClient: %v", err)
				}
				if tc.detachX {
					if _, err := cs.DetachByEmail(is, editTarget.Id, c.Email); err != nil {
						t.Fatalf("DetachByEmail: %v", err)
					}
				}
				if _, err := cs.DeleteByEmail(is, c.Email, false); err != nil {
					t.Fatalf("DeleteByEmail: %v", err)
				}
				wantPrimary := (&model.ClientRecord{Email: c.Email, CreatedAt: ts, SubID: "sub-v2"}).ClientDeleteIdentity()
				wantFallback := (&model.ClientRecord{Email: c.Email, CreatedAt: ts, SubID: "sub-v1"}).ClientDeleteIdentity()
				requirePendingDeleteIdentities(t, peerA.node.Id, c.Email, wantPrimary, wantFallback)

				if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err != nil {
					t.Fatalf("deliverNodeClientDeletes: %v", err)
				}
				if len(peerAStored) != 0 {
					t.Fatalf("peer A retained client: %v", peerAStored)
				}
				if got := peerA.bindCalls.Load(); got != tc.wantBinds {
					t.Fatalf("bind calls = %d, want %d", got, tc.wantBinds)
				}
			})
		}
	})

	t.Run("conflicting_confirmed_subids_on_same_node_fail_closed", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		nodeA := seedOfflineNode(t, "sub-conflict-a", "guid-sub-conflict-a")
		c1 := model.Client{ID: uuid.NewString(), Email: "sub-conflict@x", SubID: "sub-v1", Enable: true, CreatedAt: ts}
		c2 := c1
		c2.SubID = "sub-v2"
		seedConfirmedRemoteInbound(t, nodeA.Id, 34405, []model.Client{c1})
		seedConfirmedRemoteInbound(t, nodeA.Id, 34406, []model.Client{c2})

		if _, err := (&ClientService{}).DeleteByEmail(&InboundService{}, c1.Email, false); err != nil {
			t.Fatalf("DeleteByEmail: %v", err)
		}
		wantCanonical := (&model.ClientRecord{Email: c1.Email, CreatedAt: ts, SubID: "sub-v2"}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, nodeA.Id, c1.Email, wantCanonical, "")
	})

	t.Run("global_offline_subid_edit_before_delete_stays_fail_closed_in_quarantine", func(t *testing.T) {
		setupClientNodeOrderDB(t)
		useTestRuntimeManager(t)

		peerAStored := map[string]model.ClientRecord{
			"sub-offline@x": {Id: 202, Email: "sub-offline@x", CreatedAt: ts, SubID: "sub-old", UUID: "77777777-7777-4777-8777-777777777777"},
		}
		peerA := startBoundDeleteStubPeer(t, peerAStored)
		nodeB := seedOfflineNode(t, "sub-off-b", "guid-sub-off-b")

		c := model.Client{ID: peerAStored["sub-offline@x"].UUID, Email: "sub-offline@x", SubID: "sub-old", Enable: true, CreatedAt: ts}
		seedConfirmedRemoteInbound(t, peerA.node.Id, 34411, []model.Client{c})
		seedConfirmedRemoteInbound(t, nodeB.Id, 34412, []model.Client{c})

		cs := &ClientService{}
		is := &InboundService{}
		rec, err := cs.GetRecordByEmail(nil, c.Email)
		if err != nil {
			t.Fatalf("GetRecordByEmail: %v", err)
		}
		edited := c
		edited.SubID = "sub-new"
		if _, err := cs.Update(is, rec.Id, edited, 0); err != nil {
			t.Fatalf("Update subId while peer A offline: %v", err)
		}
		if _, err := cs.Delete(is, rec.Id, false); err != nil {
			t.Fatalf("Delete before peer A reconnect: %v", err)
		}
		wantNew := (&model.ClientRecord{Email: c.Email, CreatedAt: ts, SubID: "sub-new"}).ClientDeleteIdentity()
		requirePendingDeleteIdentities(t, peerA.node.Id, c.Email, wantNew, "")
		if err := deliverNodeClientDeletes(t.Context(), peerA.node.Id, peerA.remote, nodeMoveFences{}); err == nil {
			t.Fatal("expected receiver_identity_mismatch on offline global subId edit")
		}
		row := requirePendingDeleteIdentities(t, peerA.node.Id, c.Email, wantNew, "")
		if row.RecoveryState != "receiver_identity_mismatch" {
			t.Fatalf("recovery_state = %q, want receiver_identity_mismatch", row.RecoveryState)
		}
		if _, kept := peerAStored[c.Email]; !kept {
			t.Fatal("receiver deleted client despite identity mismatch")
		}
	})
}
