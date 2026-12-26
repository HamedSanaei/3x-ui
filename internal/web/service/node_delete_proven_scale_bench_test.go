package service

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/mhsanaei/3x-ui/v3/internal/database"
	"github.com/mhsanaei/3x-ui/v3/internal/database/model"
	"github.com/mhsanaei/3x-ui/v3/internal/web/runtime"
)

// BenchmarkNodeDeleteProvenCaptureScale measures ordinary and drifted pre-detach
// capture plus writer witness revalidation at ~223k master / ~81k peer links.
func BenchmarkNodeDeleteProvenCaptureScale(b *testing.B) {
	const (
		totalClients    = 37200
		localInbounds   = 4
		peerInbounds    = 3
		peerClientCount = 27000 // 3 * 27,000 = 81,000 peer links (+ 4 * 35,500 = 223,000 total master links)
		localClientCap  = 35500
		baseTS          = int64(1750000000000)
		earlierTS       = int64(1700000000000)
	)
	setupScaleDB(b)
	StartTrafficWriter()
	b.Cleanup(StopTrafficWriter)
	db := database.GetDB()

	nodeA := &model.Node{
		Name: "scale-peer-a", Scheme: "http", Address: "127.0.0.1", Port: 2096, BasePath: "/",
		ApiToken: "scale-tok-a", Enable: true, Status: "offline", Guid: "guid-scale-a", AllowPrivateAddress: true,
	}
	if err := db.Create(nodeA).Error; err != nil {
		b.Fatal(err)
	}

	records := make([]model.ClientRecord, totalClients)
	peerClients := make([]model.Client, peerClientCount)
	for i := range totalClients {
		email := fmt.Sprintf("scale-c-%06d@x", i)
		subID := fmt.Sprintf("sub-%06d", i)
		uid := uuid.NewString()
		records[i] = model.ClientRecord{
			Email: email, SubID: subID, UUID: uid, Enable: true, CreatedAt: baseTS,
		}
		if i < peerClientCount {
			peerClients[i] = model.Client{
				ID: uid, Email: email, SubID: subID, Enable: true, CreatedAt: baseTS,
			}
		}
	}
	if err := db.CreateInBatches(records, 500).Error; err != nil {
		b.Fatal(err)
	}

	peerSettingsBytes, err := json.Marshal(map[string]any{"decryption": "none", "clients": peerClients})
	if err != nil {
		b.Fatal(err)
	}
	peerSettings := string(peerSettingsBytes)
	emptySettings := `{"decryption":"none","clients":[]}`

	peerIBIDs := make([]int, peerInbounds)
	is := &InboundService{}
	for i := range peerInbounds {
		ib := &model.Inbound{
			UserId: 1, NodeID: &nodeA.Id, Tag: fmt.Sprintf("scale-peer-ib-%d", i), Enable: true,
			Listen: "127.0.0.1", Port: 41000 + i, Protocol: model.VLESS, Settings: peerSettings,
			StreamSettings: `{"network":"tcp","security":"none"}`, Sniffing: `{"enabled":false}`,
		}
		if err := db.Create(ib).Error; err != nil {
			b.Fatal(err)
		}
		built, bErr := is.buildInboundForNodePush(db, ib)
		if bErr != nil {
			b.Fatal(bErr)
		}
		fp := runtime.InboundWireFingerprint(built, nodeA.Id)
		if err := setInboundDeliveredFingerprintTx(db, ib.Id, nodeA.Id, fp); err != nil {
			b.Fatal(err)
		}
		peerIBIDs[i] = ib.Id
	}

	localIBIDs := make([]int, localInbounds)
	for i := range localInbounds {
		ib := &model.Inbound{
			UserId: 1, Tag: fmt.Sprintf("scale-local-ib-%d", i), Enable: true,
			Listen: "127.0.0.1", Port: 42000 + i, Protocol: model.VLESS, Settings: emptySettings,
			StreamSettings: `{"network":"tcp","security":"none"}`, Sniffing: `{"enabled":false}`,
		}
		if err := db.Create(ib).Error; err != nil {
			b.Fatal(err)
		}
		localIBIDs[i] = ib.Id
	}

	links := make([]model.ClientInbound, 0, peerInbounds*peerClientCount+localInbounds*localClientCap)
	for _, ibID := range peerIBIDs {
		for i := range peerClientCount {
			links = append(links, model.ClientInbound{ClientId: records[i].Id, InboundId: ibID})
		}
	}
	for _, ibID := range localIBIDs {
		for i := range localClientCap {
			links = append(links, model.ClientInbound{ClientId: records[i].Id, InboundId: ibID})
		}
	}
	if err := db.CreateInBatches(links, 2000).Error; err != nil {
		b.Fatal(err)
	}
	if err := db.Exec("UPDATE client_inbounds SET incarnation = 'inc-scale' WHERE incarnation = ''").Error; err != nil {
		b.Fatal(err)
	}

	warmCache := func() {
		ops := make(map[int]*fastSettingsIndex, len(peerIBIDs))
		parsed, ok := parseFastSettingsIndex(peerSettings)
		if !ok {
			b.Fatal("parseFastSettingsIndex failed")
		}
		for _, ibID := range peerIBIDs {
			ops[ibID] = parsed
		}
		applySerializedTxSettingsCacheOps(db, ops)
	}

	singleMap := map[string]*model.ClientRecord{records[0].Email: &records[0]}
	bulkMap := make(map[string]*model.ClientRecord, 50)
	for i := range 50 {
		bulkMap[records[i].Email] = &records[i]
	}

	measureCapture := func(b *testing.B, warm bool, recs map[string]*model.ClientRecord) {
		b.Helper()
		reads := trackInboundSettingsReads(b)
		b.ReportAllocs()
		b.ResetTimer()
		var totalElapsed time.Duration
		for b.Loop() {
			b.StopTimer()
			if warm {
				warmCache()
			} else {
				InvalidateAllInboundSettingsCache()
			}
			b.StartTimer()
			start := time.Now()
			plan, err := captureNodeDeleteProvenIdentities(db, is, recs, peerIBIDs)
			totalElapsed += time.Since(start)
			if err != nil {
				b.Fatal(err)
			}
			if plan != nil {
				b.Fatalf("ordinary delete unexpectedly produced fallback plan: %+v", plan)
			}
		}
		b.StopTimer()
		var totalBytes int
		for _, sz := range reads.sizes {
			totalBytes += sz
		}
		b.ReportMetric(float64(totalBytes)/float64(b.N), "settings-bytes/op")
		b.ReportMetric(float64(totalElapsed.Microseconds())/float64(b.N)/1000.0, "off-writer-ms/op")
	}

	b.Run("ordinary_single_warm_cache", func(b *testing.B) { measureCapture(b, true, singleMap) })
	b.Run("ordinary_single_cold_cache", func(b *testing.B) { measureCapture(b, false, singleMap) })
	b.Run("ordinary_bulk50_warm_cache", func(b *testing.B) { measureCapture(b, true, bulkMap) })
	b.Run("ordinary_bulk50_cold_cache", func(b *testing.B) { measureCapture(b, false, bulkMap) })

	measureDrift := func(b *testing.B, n int, warm bool) {
		driftedMap := make(map[string]*model.ClientRecord, n)
		emails := make([]string, n)
		for i := range n {
			rec := records[i]
			rec.CreatedAt = earlierTS
			driftedMap[rec.Email] = &rec
			emails[i] = rec.Email
		}
		for _, batch := range chunkStrings(emails, sqlInChunk) {
			if err := db.Model(&model.ClientRecord{}).Where("email IN ?", batch).Update("created_at", earlierTS).Error; err != nil {
				b.Fatal(err)
			}
		}
		var plan *nodeDeleteProvenPlan
		recheck := func(tx *gorm.DB) error {
			verified, err := plan.verifyBeforeMutation(tx, nodeA.Id, peerIBIDs[0], emails)
			if err != nil {
				return err
			}
			if len(verified) != n {
				return fmt.Errorf("verified=%d, want %d", len(verified), n)
			}
			return nil
		}
		b.ReportAllocs()
		b.ResetTimer()
		var offWriterTotal, writerWaitTotal, writerHoldTotal time.Duration
		for b.Loop() {
			b.StopTimer()
			if warm {
				warmCache()
			} else {
				InvalidateAllInboundSettingsCache()
			}
			b.StartTimer()
			t0 := time.Now()
			plan, err = captureNodeDeleteProvenIdentities(db, is, driftedMap, peerIBIDs)
			offWriterTotal += time.Since(t0)
			if err != nil || plan == nil {
				b.Fatalf("drifted capture: plan=%v err=%v", plan, err)
			}
			tQueued := time.Now()
			var tStart time.Time
			if err := runSerializedTx(func(tx *gorm.DB) error {
				tStart = time.Now()
				return recheck(tx)
			}); err != nil {
				b.Fatal(err)
			}
			writerWaitTotal += tStart.Sub(tQueued)
			writerHoldTotal += time.Since(tStart)
		}
		b.StopTimer()
		b.ReportMetric(float64(offWriterTotal.Microseconds())/float64(b.N)/1000.0, "off-writer-ms/op")
		b.ReportMetric(float64(writerWaitTotal.Microseconds())/float64(b.N)/1000.0, "writer-admit-ms/op")
		b.ReportMetric(float64(writerHoldTotal.Microseconds())/float64(b.N)/1000.0, "writer-hold-ms/op")
		// Count a separate recheck so callback registration and capture SQL stay out of the measurement.
		queries := countTableQueries(b, "client_inbounds", func() {
			if err := runSerializedTx(recheck); err != nil {
				b.Fatal(err)
			}
		})
		b.ReportMetric(float64(queries), "membership-selects/recheck")
	}
	for _, n := range []int{1, 50, sqlInChunk + 1} {
		name := fmt.Sprintf("drifted_bulk%d", n)
		if n == 1 {
			name = "drifted_single_off_writer_and_writer_recheck"
		}
		b.Run(name+"_warm_cache", func(b *testing.B) { measureDrift(b, n, true) })
		b.Run(name+"_cold_cache", func(b *testing.B) { measureDrift(b, n, false) })
	}
}
