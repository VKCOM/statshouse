// Copyright 2025 V Kontakte LLC
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/atomic"
	"pgregory.net/rand"

	"github.com/mailru/easyjson"

	"github.com/VKCOM/tl/pkg/rpc"

	"github.com/VKCOM/statshouse/internal/data_model"
	"github.com/VKCOM/statshouse/internal/data_model/gen2/tl"
	"github.com/VKCOM/statshouse/internal/data_model/gen2/tlmetadata"
	"github.com/VKCOM/statshouse/internal/data_model/gen2/tlstatshouse"
	"github.com/VKCOM/statshouse/internal/data_model/gen2/tlstatshouseApi"
	"github.com/VKCOM/statshouse/internal/format"
	"github.com/VKCOM/statshouse/internal/metajournal"
	"github.com/VKCOM/statshouse/internal/receiver"
	"github.com/VKCOM/statshouse/internal/vkgo/build"
)

type metadataIDName struct {
	ID   int32  `json:"id"`
	Name string `json:"name"`
}

type metadataIDsDump struct {
	Metrics  []metadataIDName `json:"metrics,omitempty"`
	Mappings []metadataIDName `json:"mappings,omitempty"`
}

type metadataIDSelector struct {
	ids  map[int32]struct{}
	from int32
	to   int32
}

const metadataDumpRequestTimeout = 30 * time.Second

func (s metadataIDSelector) match(id int32) bool {
	if id < s.from || id > s.to {
		return false
	}
	if len(s.ids) == 0 {
		return true
	}
	_, ok := s.ids[id]
	return ok
}

func mainBenchmarks() int {
	FakeBenchmarkMetricsPerSecond(argv.listenAddr)
	return 0
}

type packetPrinter struct {
}

func (w *packetPrinter) HandleMetrics(args data_model.HandlerArgs) {
	log.Printf("Parsed metric: %s\n", args.MetricBytes.String())
}

func (w *packetPrinter) HandleParseError(pkt []byte, err error) {
	log.Printf("Error parsing packet: %v\n", err)
}

func (w *packetPrinter) HandleMetricsBatchRaw([]byte) error {
	return receiver.ErrNotImplemented
}

func mainTestParser() int {
	u, err := receiver.ListenUDP("udp", argv.listenAddr, argv.bufferSizeUDP, false, nil, nil, log.Printf)
	if err != nil {
		logErr.Printf("ListenUDP: %v", err)
		return 1
	}
	logOk.Printf("Listen UDP addr %q by 1 core", argv.listenAddr)

	miniHelp := `You can send packets using command: echo '{"metrics":[{"name":"sentry_issues","tags":{"env":"dev","1":"ok","2":"unknown"},"counter":1}]}' | nc -u 127.0.0.1 13337`
	miniHelp2 := `You can resend packet printed in hex using command: echo "39025856..00001840" | xxd -r -p - | nc -u 127.0.0.1 13337`

	logOk.Printf("%s", miniHelp)
	logOk.Printf("%s", miniHelp2)

	w := &packetPrinter{}

	if err = u.Serve(nil, w); err != nil {
		logErr.Printf("Serve: %v", err)
		return 1
	}
	return 0
}

func mainTestMap() int {
	client, _ := argvCreateClient()
	metajournal.TestMapper(argv.AggregatorAddresses, argv.mapString, client)
	return 0
}

func mainTestLongpoll() int {
	client, _ := argvCreateClient()
	metajournal.TestLongpoll(argv.AggregatorAddresses, client, 60)
	return 0
}

func mainSimpleFSyncTest() int {
	const smallName = "fsync.small.test"
	const bigName = "fsync.big.test"
	const bigSize = 1 << 30
	const smallSize = 1 << 12
	small, err := os.OpenFile(smallName, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0666)
	if err != nil {
		log.Fatalf("failed to create %q: %v", smallName, err)
	}
	big, err := os.OpenFile(bigName, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0666)
	if err != nil {
		log.Fatalf("failed to create %q: %v", bigName, err)
	}
	var chunk [1 << 16]byte
	rnd := rand.New()
	_, _ = rnd.Read(chunk[:])
	total := 0
	log.Printf("filling disk cache by writing %d of %q and %d of %q", bigSize, bigName, smallSize, smallName)
	for ; total < bigSize; total += len(chunk) {
		if _, err = big.Write(chunk[:]); err != nil {
			log.Fatalf("failed to write %q: %v", bigName, err)
		}
	}
	if _, err = small.Write(chunk[:smallSize]); err != nil {
		log.Fatalf("failed to write %q: %v", smallName, err)
	}
	simpleFSync(small)
	simpleFSync(small)
	simpleFSync(big)
	simpleFSync(big)
	_ = small.Close()
	_ = big.Close()
	_ = os.Remove(smallName)
	_ = os.Remove(bigName)
	return 0
}

func simpleFSync(f *os.File) {
	log.Printf("performing fsync of %q", f.Name())
	now := time.Now()
	// on MAC OS X try also
	// _, _, err := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), syscall.F_FULLFSYNC, 0)
	if err := f.Sync(); err != nil {
		log.Fatalf("failed to fsync %q: %v", f.Name(), err)
	}
	log.Printf("elapsed %v", time.Since(now))
}

func FakeBenchmarkMetricsPerSecond(listenAddr string) {
	// Not sure if this function still works and gives some useful data.
	// When you need it next time, please fix.
	const almostReceiveOnly = false // do not spend time on mapping
	const testFastPath = true       // or slow path
	const keyPrefix = "__benchmark"

	dolphinLoader := func(ctx context.Context, lastVersion int64, returnIfEmpty bool) ([]tlmetadata.Event, int64, error) {
		if returnIfEmpty {
			return nil, lastVersion, nil
		}
		if lastVersion != 0 {
			time.Sleep(time.Second * 30) // long poll to avoid printing in console)
			return nil, lastVersion, nil
		}
		result := &format.MetricMetaValue{
			MetricID: 1,
			Name:     "metric1",
			Tags:     []format.MetricMetaTag{{Name: "env"}, {Name: "k1"}, {Name: "k2"}, {Name: "k3"}, {Name: "k4", RawKind: "int"}, {Name: "k5"}},
		}
		_ = result.RestoreCachedInfo()
		data, err := result.MarshalBinary()
		return []tlmetadata.Event{{
			Id:         int64(result.MetricID),
			Name:       result.Name,
			EventType:  0,
			Unused:     0,
			Version:    1,
			UpdateTime: 1,
			Data:       string(data),
		}}, 1, err
	}
	//pmcLoader := func(ctxParent context.Context, key string, floodLimitKey interface{}) (pcache.Value, time.Duration, error) {
	//	key = strings.TrimPrefix(key, keyPrefix)
	//	i, err := strconv.Atoi(key)
	//	if err != nil {
	//		return nil, time.Second * 1000, err
	//	}
	//	return pcache.Int32ToValue(int32(i)), time.Second * 1000, nil
	//}

	var wrongID atomic.Int64
	var wrongTag1 atomic.Int64
	var mapError atomic.Int64
	var goodMetric atomic.Int64
	var parseErrors atomic.Int64
	var validateErrors atomic.Int64
	var sentMetric atomic.Int64
	var recvMetric atomic.Int64
	var recvMetric2 atomic.Int64

	go func() {   // printStats
		for { // forever
			time.Sleep(time.Second)
			bad := wrongID.Load() + wrongTag1.Load() + parseErrors.Load() + validateErrors.Load() + mapError.Load()
			fmt.Printf("Sent %d Received %d %d Success %d Errors %d\n", sentMetric.Load(), recvMetric.Load(), recvMetric2.Load(), goodMetric.Load(), bad)
			sentMetric.Store(0)
			recvMetric.Store(0)
			recvMetric2.Store(0)
			goodMetric.Store(0)
			wrongID.Store(0)
			wrongTag1.Store(0)
			parseErrors.Store(0)
			validateErrors.Store(0)
			mapError.Store(0)
		}
	}()
	/*
		handleMappedMetric := func(m tlstatshouse.MetricBytes, h data_model.MappedMetricHeader) {
			if h.IngestionStatus != 0 {
				mapError.Inc()
				return
			}
			if h.Key.Metric != 1 {
				wrongID.Inc()
				return
			}
			if testFastPath && h.Key.Tags[1] != 1 {
				wrongTag1.Inc()
				return
			}
			goodMetric.Inc()
		}
	*/
	metricStorage := metajournal.MakeMetricsStorage(nil)
	journal := metajournal.MakeJournalFast(data_model.NewChunkedStorageNop(), data_model.JournalDDOSProtectionTimeout, false, []metajournal.ApplyEvent{metricStorage.ApplyEvent})
	journal.Start(nil, nil, dolphinLoader)

	recv, err := receiver.ListenUDP("udp", listenAddr, receiver.DefaultConnBufSize, true, nil, nil, nil)
	if err != nil {
		log.Fatalf("%v", err)
	}
	recv2, err := receiver.ListenUDP("udp", listenAddr, receiver.DefaultConnBufSize, true, nil, nil, nil)
	if err != nil {
		log.Fatalf("%v", err)
	}
	writeFunc := func() {
		conn, err := net.Dial("udp", listenAddr)
		if err != nil {
			log.Fatalf("[statlogs] failed to dial statshouse: %v", err)
			return
		}
		uconn := conn.(*net.UDPConn)
		args := tlstatshouse.AddMetricsBatchBytes{
			FieldsMask: 0,
			Metrics: []tlstatshouse.MetricBytes{{
				FieldsMask: 0,
				Name:       []byte("metric1"),
				Tags: []tl.DictFieldStringStringBytes{{Key: []byte("1"), Value: []byte(keyPrefix + "1")},
					{Key: []byte("2"), Value: []byte(keyPrefix + "2")},
					{Key: []byte("3"), Value: []byte(keyPrefix + "3")},
					{Key: []byte("4"), Value: []byte("404")},
					{Key: []byte("5"), Value: []byte(keyPrefix + "5")},
				},
			}},
		}
		args.Metrics[0].SetCounter(5)
		args.Metrics[0].SetValue([]float64{1, 2, 3, 4, 5})
		var w []byte
		for len(w) < 60000 {
			w = args.WriteTL1Boxed(w)
		}
		// _ = args.WriteTL1Boxed(&w)
		for {
			if !testFastPath {
				w = w[:0]
				args.Metrics[0].Tags[0].Value = append(args.Metrics[0].Tags[0].Value[:0], keyPrefix...)
				args.Metrics[0].Tags[0].Value = strconv.AppendInt(args.Metrics[0].Tags[0].Value, int64(rand.New().Int31()), 10)
				w = args.WriteTL1Boxed(w)
			}
			sentMetric.Inc()
			if _, err := uconn.Write(w); err != nil {
				log.Fatalf("[statlogs] failed to write statshouse: %v", err)
			}
			// if sentMetric%1000 == 0 { uncomment to limit sending speed
			//	time.Sleep(time.Millisecond)
			// }
		}
	}
	//  linux performs stable sharding to receivers by hash of source port|dst port, so you may need several launches until load is spread
	go writeFunc() // Uncomment writers as needed.
	go writeFunc()
	// go writeFunc()
	// go writeFunc()
	serveFunc := func(u *receiver.UDP, rm *atomic.Int64) error {
		return u.Serve(nil, receiver.CallbackHandler{
			Metrics: func(m *tlstatshouse.MetricBytes) {
				r := rm.Inc()
				if almostReceiveOnly && r%1024 != 0 {
					return
				}
			},
			ParseError: func(pkt []byte, err error) {
				parseErrors.Inc()
			},
		})
	}
	go func() {
		serveErr2 := serveFunc(recv2, &recvMetric2)
		if serveErr2 != nil {
			log.Fatalf("%v", serveErr2)
		}
	}()
	serveErr := serveFunc(recv, &recvMetric)
	if serveErr != nil {
		log.Fatalf("%v", serveErr)
	}
}

func mainTLClient() int {
	client, _ := argvCreateClient()

	// use like this
	// echo '{"metrics":[{"name":"gbuteyko_investigation","tags":{"env":"dev","1":"I_test_statshouse","2":"1"},"counter":1}]}' | /usr/share/engine/bin/statshouse --new-conveyor=tlclient --statshouse-addr=localhost:13333
	tlclient := tlstatshouse.Client{
		Client:  client,
		Network: argv.statshouseNet,
		Address: argv.statshouseAddr,
	}
	pkt, err := io.ReadAll(os.Stdin)
	if err != nil && err != io.EOF {
		_, _ = fmt.Fprintf(os.Stderr, "read JSON from stdin failed - %v", err)
		return 1
	}
	var batch tlstatshouse.AddMetricsBatchBytes
	if err := batch.UnmarshalJSON(pkt); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "parsing metric batch failed - %v", err)
		return 1
	}
	var ret tl.True
	extra := rpc.InvokeReqExtra{FailIfNoConnection: true}
	ctx, cancel := context.WithTimeout(context.Background(), argv.tlclientTimeout)
	defer cancel()
	if err := tlclient.AddMetricsBatchBytes(ctx, batch, &extra, &ret); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "addMetricsBatch failed - %v", err)
		return 1
	}
	log.Printf("Success")
	return 0
}

func mainModules() int {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		log.Printf("Failed to read build info")
		return 1
	}
	for _, dep := range bi.Deps {
		fmt.Printf("%s %s\n", dep.Path, dep.Version)
	}
	return 0
}

// statshouse$ echo '{"fields_mask":24, "access_token":"","intValue":1}' | target/statshouse tlclient.api --api-addr=127.0.0.1:10889 --tl2
// 2025/12/23 16:39:18 {"intValue":0,"stringValue":"boot3879"}
// statshouse$ echo '{"fields_mask":24, "access_token":"","intValue":1}' | target/statshouse tlclient.api --api-addr=127.0.0.1:10889 --tl2
// statshouseApi.getMapping failed - statshouseApi.getMapping request to tcp4://0@127.0.0.1:10889 failed: context deadline exceeded
func mainTLClientAPI(tlVersion int) int {
	client, _ := argvCreateClient()

	tlapiclient := tlstatshouseApi.Client{
		Client:  client,
		Network: argv.statshouseNet,
		Address: argv.statshouseAddr,
	}
	pkt, err := io.ReadAll(os.Stdin)
	if err != nil && err != io.EOF {
		_, _ = fmt.Fprintf(os.Stderr, "read JSON from stdin failed - %v", err)
		return 1
	}
	var batch tlstatshouseApi.GetMapping
	if err := batch.UnmarshalJSON(pkt); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "parsing statshouseApi.getMapping failed - %v", err)
		return 1
	}
	var ret tlstatshouseApi.GetMappingResponse
	extra := rpc.InvokeReqExtra{FailIfNoConnection: true, PreferTLVersion: tlVersion}
	ctx, cancel := context.WithTimeout(context.Background(), argv.tlclientTimeout)
	defer cancel()
	if err := tlapiclient.GetMapping(ctx, batch, &extra, &ret); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "statshouseApi.getMapping failed - %v", err)
		return 1
	}
	str, err := batch.WriteResultJSON(nil, ret)
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "statshouseApi.getMapping result failed to serialize into JSON - %v", err)
	}

	log.Printf("%s\n", str)
	return 0
}

func mainTLClientAPIStub(tlVersion int) int {
	client, _ := argvCreateClient()

	tlapiclient := tlstatshouseApi.Client{
		Client:  client,
		Network: argv.statshouseNet,
		Address: argv.statshouseAddr,
	}
	var requests []tlstatshouseApi.GetQuery
	query := tlstatshouseApi.Query{
		Version:    2,
		TopN:       -1,
		MetricName: "__agg_bucket_receive_delay_sec",
		TimeFrom:   1649764763,
		TimeTo:     1658404763,
		Interval:   "86400s",
		Function:   tlstatshouseApi.FnCount(),
	}
	query.SetWhat([]tlstatshouseApi.Function{tlstatshouseApi.FnCount()})
	rr := tlstatshouseApi.GetQuery{
		Query: query,
	}
	requests = append(requests, rr)

	rr.Query.GroupBy = []string{"2", "3", "4", "5", "6"}
	// requests = append(requests, rr)

	// rr.Query.TimeShift = []int64{-86400}
	rr.Query.Filter = []tlstatshouseApi.Filter{
		{
			Key: "1",
			Values: []tlstatshouseApi.TagValue{
				{
					In:    true,
					Flag:  tlstatshouseApi.FlagRaw(),
					Value: "348099029",
				},
			},
		},
	}
	requests = append(requests, rr)

	ctx := context.Background()
	for _, request := range requests {
		extra := rpc.InvokeReqExtra{FailIfNoConnection: true, PreferTLVersion: tlVersion}
		var ret tlstatshouseApi.QueryResponse
		if err := tlapiclient.GetQuery(ctx, request, &extra, &ret); err != nil {
			log.Fatalf("tlapiclient.GetQuery failed - %v", err)
		}

		log.Printf("response: %v\n\n", ret)
		log.Printf("points: %v\n\n", len(ret.Series.Time))

		for _, cid := range ret.ChunkIds {
			var rc tlstatshouseApi.ChunkResponse
			if err := tlapiclient.GetChunk(ctx, tlstatshouseApi.GetChunk{ResponseId: ret.ResponseId, ChunkId: cid}, nil, &rc); err != nil {
				log.Fatalf("tlapiclient.GetChunk failed - %v", err)
			}

			log.Printf("chunk response: %v\n\n", rc)
		}

		if ret.ResponseId > 0 {
			var cc tlstatshouseApi.ReleaseChunksResponse
			if err := tlapiclient.ReleaseChunks(ctx, tlstatshouseApi.ReleaseChunks{ResponseId: ret.ResponseId}, nil, &cc); err != nil {
				log.Fatalf("tlapiclient.ReleaseChunks failed - %v", err)
			}
			log.Printf("ReleaseChunks response: %#v\n\n", cc)
		}
	}
	return 0
}

func mainTagMapping() int {
	// Create metadata client
	var (
		aesPwd = readAESPwd()
		client = tlmetadata.Client{
			Client: rpc.NewClient(
				// rpc.ClientWithProtocolVersion(rpc.LatestProtocolVersion),
				rpc.ClientWithLogf(log.Printf),
				rpc.ClientWithCryptoKey(aesPwd),
				rpc.ClientWithTrustedSubnetGroups(argv.trustedSubnetGroupsFlag.GetOrDefault(rpc.SplitSubnetsString(build.TrustedSubnetGroups(""))))),
			Network: argv.metadataNet,
			Address: argv.metadataAddr,
			ActorID: argv.metadataActorID,
		}
	)
	// Run tag mapping queries
	for _, tag := range strings.Split(argv.tags, ",") {
		if len(tag) == 0 {
			continue
		}
		var (
			qry = tlmetadata.GetMapping{Metric: argv.metric, Key: tag}
			ret tlmetadata.GetMappingResponse
			err = client.GetMapping(context.Background(), qry, nil, &ret)
		)
		if err != nil {
			fmt.Printf("%q ERROR <%v>\n", tag, err)
		} else if res, ok := ret.AsGetMappingResponse(); ok {
			fmt.Printf("%q -> %d\n", tag, res.Id)
		} else {
			fmt.Printf("%q NOT FOUND\n", tag)
		}
	}
	if argv.budget != 0 {
		var ( // Set mapping budget
			arg = tlmetadata.ResetFlood2{Metric: argv.metric}
			res tlmetadata.ResetFloodResponse2
		)
		if argv.budget > 0 {
			arg.SetValue(int32(argv.budget))
		}
		err := client.ResetFlood2(context.Background(), arg, nil, &res)
		if err == nil {
			fmt.Printf("%q set mapping budget %d, was %d, now %d\n", argv.metric, argv.budget, res.BudgetBefore, res.BudgetAfter)
		} else {
			fmt.Printf("%q ERROR <%v> setting mapping budget %d\n", argv.metric, err, argv.budget)
		}
	}
	return 0
}

func mainPutTagBootstrap() int {
	// Accept JSON from stdin: [{"str": "tag1", "value": 123}, ...]
	var input []struct {
		Str   string `json:"str"`
		Value int32  `json:"value"`
	}
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		fmt.Fprintf(os.Stderr, "failed to decode input: %v\n", err)
		return 1
	}

	aesPwd := readAESPwd()
	client := tlmetadata.Client{
		Client: rpc.NewClient(
			// rpc.ClientWithProtocolVersion(rpc.LatestProtocolVersion),
			rpc.ClientWithLogf(log.Printf),
			rpc.ClientWithCryptoKey(aesPwd),
			rpc.ClientWithTrustedSubnetGroups(argv.trustedSubnetGroupsFlag.GetOrDefault(rpc.SplitSubnetsString(build.TrustedSubnetGroups(""))))),
		Network: argv.metadataNet,
		Address: argv.metadataAddr,
		ActorID: argv.metadataActorID,
	}

	mappings := make([]tlstatshouse.Mapping, 0, len(input))
	for _, pair := range input {
		mappings = append(mappings, tlstatshouse.Mapping{Str: pair.Str, Value: pair.Value})
	}

	args := tlmetadata.PutTagMappingBootstrap{
		Mappings: mappings,
	}
	var ret tlstatshouse.PutTagMappingBootstrapResult
	err := client.PutTagMappingBootstrap(context.Background(), args, nil, &ret)
	if err != nil {
		fmt.Fprintf(os.Stderr, "PutTagMappingBootstrap error: %v\n", err)
		return 1
	}
	fmt.Printf("Inserted %d mappings\n", ret.CountInserted)
	return 0
}

func mainPublishTagDrafts() int {
	client := tlmetadata.Client{
		Client: rpc.NewClient(
			// rpc.ClientWithProtocolVersion(rpc.LatestProtocolVersion),
			rpc.ClientWithCryptoKey(readAESPwd()),
			rpc.ClientWithTrustedSubnetGroups(argv.trustedSubnetGroupsFlag.GetOrDefault(rpc.SplitSubnetsString(build.TrustedSubnetGroups(""))))),
		Network: argv.metadataNet,
		Address: argv.metadataAddr,
		ActorID: argv.metadataActorID,
	}
	loader := metajournal.NewMetricMetaLoader(&client, metajournal.DefaultMetaTimeout)
	var (
		config   data_model.KnownTags
		storage  *metajournal.MetricsStorage
		workMu   sync.Mutex
		work     = make(map[int32]map[int32]format.MetricMetaValue)
		workCond = sync.NewCond(&workMu)
	)
	applyPromConfig := func(configID int32, configString string) {
		switch configID {
		case format.KnownTagsConfigID:
			v, err := data_model.ParseKnownTags([]byte(configString), storage)
			fmt.Fprintln(os.Stderr, configString)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				break
			}
			workCond.L.Lock()
			config = v
			workCond.L.Unlock()
		}
	}
	applyEvents := func(newEntries []tlmetadata.Event) {
		var n int
		for _, e := range newEntries {
			switch e.EventType {
			case format.MetricEvent:
				meta := format.MetricMetaValue{}
				err := meta.UnmarshalBinary([]byte(e.Data))
				if err != nil {
					fmt.Fprintln(os.Stderr, e.Data)
					fmt.Fprintln(os.Stderr, err)
					continue
				}
				if meta.NamespaceID == 0 || meta.NamespaceID == format.BuiltinNamespaceIDDefault {
					continue
				}
				if len(meta.TagsDraft) == 0 {
					continue
				}
				// log.Printf("FOUND tag draft %s\n", meta.Name)
				workCond.L.Lock()
				if m := work[meta.NamespaceID]; m != nil {
					m[meta.MetricID] = meta
				} else {
					work[meta.NamespaceID] = map[int32]format.MetricMetaValue{meta.MetricID: meta}
				}
				workCond.L.Unlock()
				n++
			}
		}
		if n != 0 {
			workCond.Signal()
		}
	}
	storage = metajournal.MakeMetricsStorage(applyPromConfig)
	journal := metajournal.MakeJournalFast(data_model.NewChunkedStorageNop(), data_model.JournalDDOSProtectionTimeout, false,
		[]metajournal.ApplyEvent{storage.ApplyEvent, applyEvents}) // order important
	journal.Start(nil, nil, loader.LoadJournal)
	fmt.Println("Press <Enter> to start publishing tag drafts")
	if argv.dryRun {
		fmt.Println("DRY RUN!")
	}
	fmt.Println()
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	fmt.Println("Start publishing tag drafts!")
	for {
		var meta format.MetricMetaValue
		workCond.L.Lock()
	outer:
		for {
			var ns map[int32]format.MetricMetaValue
			for _, v := range work {
				if len(v) != 0 {
					ns = v
					break
				}
			}
			if len(ns) == 0 {
				workCond.Wait()
				continue
			}
			for k, v := range ns {
				meta = v
				delete(ns, k)
				break outer
			}
		}
		workCond.L.Unlock()
		v := storage.GetMetaMetric(meta.MetricID)
		if v == nil {
			_, _ = fmt.Fprintf(os.Stderr, "Failed to get metric %q\n", meta.Name)
			continue
		}
		meta = *v
		workCond.L.Lock()
		n := config.PublishDraftTags(&meta)
		workCond.L.Unlock()
		if n == 0 {
			continue
		}
		fmt.Println(meta.NamespaceID, meta.Name, meta.Version)
		if argv.dryRun {
			continue
		}
		if err := meta.BeforeSavingCheck(); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			continue
		}
		if err := meta.RestoreCachedInfo(); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			continue
		}

		var err error
		meta, err = storage.SaveMetric(context.Background(), loader, meta, "")
		if err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			continue
		}
		err = storage.WaitVersion(context.Background(), meta.Version)
		if err != nil {
			log.Fatal(err)
		}
	}
}

// check memory consumption in htop, on December 2025 it is around 150 MB.
// if m.name2Tag is completely removed, it will drop to 130 MB.

//func massUpdateMetadata2() int {
//	client := tlmetadata.Client{
//		Client: rpc.NewClient(
//			// rpc.ClientWithProtocolVersion(rpc.LatestProtocolVersion),
//			rpc.ClientWithCryptoKey(readAESPwd()),
//			rpc.ClientWithTrustedSubnetGroups(rpc.SplitSubnetsString(build.TrustedSubnetGroups("")))),
//		Network: argv.metadataNet,
//		Address: argv.metadataAddr,
//		ActorID: argv.metadataActorID,
//	}
//	loader := metajournal.NewMetricMetaLoader(&client, metajournal.DefaultMetaTimeout)
//	storage := metajournal.MakeMetricsStorage(nil)
//	journal := metajournal.MakeJournalFast(data_model.NewChunkedStorageNop(), data_model.JournalDDOSProtectionTimeout, true,
//		[]metajournal.ApplyEvent{storage.ApplyEvent})
//	journal.Start(nil, nil, loader.LoadJournal)
//	fmt.Println("Press <Enter> to start updating metadata")
//	if argv.dryRun {
//		fmt.Println("DRY RUN!")
//	}
//	ctx, cancel := context.WithCancel(context.Background())
//	go func() {
//		for {
//			v, h := journal.VersionHash()
//			fmt.Printf("journal compact version %d/%d hash %s\n",
//				v, journal.LastKnownVersion(), h)
//			select {
//			case <-time.After(time.Second):
//			case <-ctx.Done():
//				return
//			}
//		}
//	}()
//	fmt.Println()
//	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
//	cancel()
//	return 0
//}

func massUpdateMetadata() int {
	client := tlmetadata.Client{
		Client: rpc.NewClient(
			// rpc.ClientWithProtocolVersion(rpc.LatestProtocolVersion),
			rpc.ClientWithCryptoKey(readAESPwd()),
			rpc.ClientWithTrustedSubnetGroups(argv.trustedSubnetGroupsFlag.GetOrDefault(rpc.SplitSubnetsString(build.TrustedSubnetGroups(""))))),
		Network: argv.metadataNet,
		Address: argv.metadataAddr,
		ActorID: argv.metadataActorID,
	}
	loader := metajournal.NewMetricMetaLoader(&client, metajournal.DefaultMetaTimeout)
	storage := metajournal.MakeMetricsStorage(nil)
	storage2 := metajournal.MakeMetricsStorage(nil)
	journal := metajournal.MakeJournalFast(data_model.NewChunkedStorageNop(), data_model.JournalDDOSProtectionTimeout, false,
		[]metajournal.ApplyEvent{storage.ApplyEvent})
	journal.Start(nil, nil, loader.LoadJournal)
	journalCompact := metajournal.MakeJournalFast(data_model.NewChunkedStorageNop(), data_model.JournalDDOSProtectionTimeout, true,
		[]metajournal.ApplyEvent{storage2.ApplyEvent})
	journalCompact.Start(nil, nil, loader.LoadJournal)
	fmt.Println("Press <Enter> to start updating metadata")
	if argv.dryRun {
		fmt.Println("DRY RUN!")
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			v, h := journal.VersionHash()
			v2, h2 := journalCompact.VersionHash()
			fmt.Printf("journal version %d/%d hash %s, compact version %d/%d hash %s\n",
				v, journal.LastKnownVersion(), h, v2, journalCompact.LastKnownVersion(), h2)
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return
			}
		}
	}()
	fmt.Println()
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	cancel()
	list := storage.GetMetaMetricList(true)
	slices.SortFunc(list, func(a, b *format.MetricMetaValue) int {
		return cmp.Compare(a.MetricID, b.MetricID)
	})
	list2 := storage2.GetMetaMetricList(true)
	slices.SortFunc(list2, func(a, b *format.MetricMetaValue) int {
		return cmp.Compare(a.MetricID, b.MetricID)
	})
	_, _ = fmt.Fprintf(os.Stderr, "Starting list of %d metrics\n", len(list))
	found := 0
	//for _, meta := range list {
	//	//if !strings.HasPrefix(meta.Name, "gbuteyko") {
	//	//	continue
	//	//}
	//	shardNum := uint32(meta.MetricID) % 16
	//	switch meta.ShardStrategy {
	//	case format.ShardFixed: // great, our favorite
	//		//if meta.ShardNum != shardNum { // all new metrics assigned randomly
	//		//	_, _ = fmt.Fprintf(os.Stderr, "info: Metric %d (%q) fixed shard_key (%d) != automatic fixed shard_key (%d)\n", meta.MetricID, meta.Name, meta.ShardNum+1, shardNum+1)
	//		//}
	//		continue
	//	case format.ShardByTagsHash, format.ShardBuiltinDist:
	//		_, _ = fmt.Fprintf(os.Stderr, "warning: Metric %d (%q) uncommon strategy %s shard_key %d\n", meta.MetricID, meta.Name, meta.ShardStrategy, meta.ShardNum+1)
	//		continue
	//	case "": // break to code below
	//	default:
	//		_, _ = fmt.Fprintf(os.Stderr, "alarm: Metric %d (%q) unknown strategy %s shard_key %d\n", meta.MetricID, meta.Name, meta.ShardStrategy, meta.ShardNum+1)
	//		continue
	//	}
	//	if found >= argv.maxUpdates {
	//		break
	//	}
	//	found++
	//	_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) old strategy %s shard_key %d move to shard_key %d\n", meta.MetricID, meta.Name, meta.ShardStrategy, meta.ShardNum+1, shardNum+1)
	//	if argv.dryRun {
	//		continue
	//	}
	//	meta2 := *meta
	//	meta2.ShardNum = shardNum
	//	meta2.ShardStrategy = format.ShardFixed
	//	_, _ = fmt.Fprintf(os.Stderr, "SAVING!!!\n")
	//	var err error
	//	meta2, err = loader.SaveMetric(context.Background(), meta2, "")
	//	if err != nil {
	//		_, _ = fmt.Fprintln(os.Stderr, err)
	//		continue
	//	}
	//	err = storage.WaitVersion(context.Background(), meta.Version)
	//	if err != nil {
	//		log.Fatal(err)
	//	}
	//}
	checkSameTag := func(meta *format.MetricMetaValue, name string) bool {
		nameBytes := []byte(name)
		t1, legacy1 := meta.Name2TagAgentFastBytes(nameBytes)
		t2, legacy2 := meta.APICompatGetTagFromBytes(nameBytes)
		if t1 == nil && t2 == nil {
			return true
		}
		if t1 != nil && t2 == nil {
			_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) tag=%s t1=%d t2=nil\n", meta.MetricID, meta.Name, name, t1.Index)
			return false
		}
		if t1 == nil && t2 != nil {
			_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) tag=%s t1=nil t2=%d\n", meta.MetricID, meta.Name, name, t2.Index)
			return false
		}
		if t1.Index != t2.Index && (t1.Index != 47 || t2.Index != -1) {
			_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) tag=%s t1=%d t2=%d\n", meta.MetricID, meta.Name, name, t1.Index, t2.Index)
			return false
		}
		if legacy1 != legacy2 {
			_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) tag=%s legacy1=%v legacy2=%v\n", meta.MetricID, meta.Name, name, legacy1, legacy2)
			return false
		}
		return true
	}
	for _, meta := range list {
		//if !strings.HasPrefix(meta.Name, "gbuteyko_test") {
		//	continue
		//}
		special := !checkSameTag(meta, "0")
		special = !checkSameTag(meta, "1") || special
		special = !checkSameTag(meta, "15") || special
		special = !checkSameTag(meta, "45") || special
		special = !checkSameTag(meta, "47") || special
		special = !checkSameTag(meta, "key0") || special
		special = !checkSameTag(meta, "key1") || special
		special = !checkSameTag(meta, "key15") || special
		// special = !checkSameTag(meta, "key45") || special
		special = !checkSameTag(meta, "_s") || special
		// special = !checkSameTag(meta, "skey") || special
		special = !checkSameTag(meta, "_h") || special
		special = !checkSameTag(meta, meta.StringTopName) || special
		for _, t := range meta.Tags {
			special = !checkSameTag(meta, t.Name) || special
		}
		//if meta.StringTopName != "" {
		//	_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) StringTopName description: %q\n", meta.MetricID, meta.Name, meta.StringTopName)
		//	special = true
		//}
		//if meta.StringTopDescription != "" {
		//	_, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) StringTopDescription description: %q\n", meta.MetricID, meta.Name, meta.StringTopDescription)
		//	special = true
		//}
		if !special {
			continue
		}
		if found >= argv.maxUpdates {
			break
		}
		found++
		// metricBytes, _ := easyjson.Marshal(meta)
		// _, _ = fmt.Fprintf(os.Stderr, "Metric %d (%q) will edit\n%s\n", meta.MetricID, meta.Name, metricBytes)
		if argv.dryRun {
			continue
		}
		meta2 := *meta
		//meta2.ShardFixedKey = 2
		//meta2.ShardFixedKey2 = 0
		//meta2.ShardFixedKey2Timestamp = 0 //uint32((time.Now().Unix()+60+59)/60) * 60
		metricBytes, _ := easyjson.Marshal(meta2)
		_, _ = fmt.Fprintf(os.Stderr, "SAVING!!!\n%s\n", metricBytes)
		var err error
		_, err = storage.SaveMetric(context.Background(), loader, meta2, "")
		if err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			continue
		}
		err = storage.WaitVersion(context.Background(), meta.Version)
		if err != nil {
			log.Fatal(err)
		}
	}
	for _, meta := range list {
		meta2 := storage2.GetMetaMetric(meta.MetricID)
		if meta2 != nil && format.SameCompactMetric(meta, meta2) {
			continue
		}
		if found >= argv.maxUpdates {
			break
		}
		found++
		if meta2 == nil {
			_, _ = fmt.Fprintf(os.Stderr, "Not in compact journal: %d %s\n", meta.MetricID, meta.Name)
			continue
		}
		_, _ = fmt.Fprintf(os.Stderr, "Different in compact journal: %d %s\n", meta.MetricID, meta.Name)
		metricBytes, _ := easyjson.Marshal(meta)
		metricBytes2, _ := easyjson.Marshal(meta2)
		_, _ = fmt.Fprintf(os.Stderr, "\t%s\n", metricBytes)
		_, _ = fmt.Fprintf(os.Stderr, "\t%s\n", metricBytes2)

		// deep enough copy here
		//meta2 := *meta
		//meta2.Tags = append([]format.MetricMetaTag{}, meta2.Tags...)
		//if !fixMeta(&meta2) {
		//	continue
		//}
		//if found >= argv.maxUpdates {
		//	break
		//}
		//found++
		//_, _ = fmt.Fprintf(os.Stderr, "%d/%d %d %d %s %d\n", i, len(list), meta.NamespaceID, meta.MetricID, meta.Name, meta.Version)
		//if err := meta2.BeforeSavingCheck(); err != nil {
		//	_, _ = fmt.Fprintln(os.Stderr, err)
		//	continue
		//}
		//if err := meta2.RestoreCachedInfo(); err != nil {
		//	_, _ = fmt.Fprintln(os.Stderr, err)
		//	continue
		//}
		//metricBytes, _ := easyjson.Marshal(meta)
		//metricBytes2, _ := easyjson.Marshal(meta2)
		//_, _ = fmt.Fprintf(os.Stderr, "\t%s\n", metricBytes)
		//_, _ = fmt.Fprintf(os.Stderr, "\t%s\n", metricBytes2)
		//if !format.SameCompactMetric(&meta2, meta) {
		//	_, _ = fmt.Fprintf(os.Stderr, "STOP!!! SameCompactMetric returned false\n")
		//}
		//if argv.dryRun {
		//	continue
		//}
		////_, _ = fmt.Fprintf(os.Stderr, "SAVING!!!\n")
		//var err error
		//meta2, err = loader.SaveMetric(context.Background(), meta2, "")
		//if err != nil {
		//	_, _ = fmt.Fprintln(os.Stderr, err)
		//	continue
		//}
		//err = storage.WaitVersion(context.Background(), meta.Version)
		//if err != nil {
		//	log.Fatal(err)
		//}
	}
	for _, meta2 := range list2 {
		meta := storage.GetMetaMetric(meta2.MetricID)
		if meta != nil {
			continue
		}
		if found >= argv.maxUpdates {
			break
		}
		found++
		_, _ = fmt.Fprintf(os.Stderr, "Not in normal journal: %d %s\n", meta2.MetricID, meta2.Name)
	}
	_, _ = fmt.Fprintf(os.Stderr, "Finished list of %d metrics, %d found of %d --max-updates\n", len(list), found, argv.maxUpdates)
	// journal.Compare(journalCompact)
	return 0
}

// dump_metadata_ids usage examples:
// statshouse dump_metadata_ids <...> --what=all --output=metadata_ids.json
// statshouse dump_metadata_ids <...> --what=metrics --print
// statshouse dump_metadata_ids <...> --what=mappings [--id-from=1000] [--id-to=2000]
// statshouse dump_metadata_ids <...> --what=mappings [--ids=42,77] --print
// required options in <...> :
// --metadata-net=unix --metadata-addr=<addr> --metadata-actor-id=<id>
func dumpMetadataIDs() int {
	includeMetrics, includeMappings, err := parseMetadataDumpWhat(argv.metadataDumpWhat)
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if argv.metadataDumpBatchSize <= 0 {
		_, _ = fmt.Fprintln(os.Stderr, "batch-size must be > 0")
		return 1
	}
	if argv.metadataDumpIDFrom < -(1<<31) || argv.metadataDumpIDFrom > (1<<31)-1 {
		_, _ = fmt.Fprintf(os.Stderr, "id-from %d is out of int32 range\n", argv.metadataDumpIDFrom)
		return 1
	}
	if argv.metadataDumpIDTo < -(1<<31) || argv.metadataDumpIDTo > (1<<31)-1 {
		_, _ = fmt.Fprintf(os.Stderr, "id-to %d is out of int32 range\n", argv.metadataDumpIDTo)
		return 1
	}
	selector, sortedIDs, err := parseMetadataIDSelector(argv.metadataDumpIDs, int32(argv.metadataDumpIDFrom), int32(argv.metadataDumpIDTo))
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		return 1
	}

	client := tlmetadata.Client{
		Client: rpc.NewClient(
			rpc.ClientWithCryptoKey(readAESPwd()),
			rpc.ClientWithTrustedSubnetGroups(argv.trustedSubnetGroupsFlag.GetOrDefault(rpc.SplitSubnetsString(build.TrustedSubnetGroups(""))))),
		Network: argv.metadataNet,
		Address: argv.metadataAddr,
		ActorID: argv.metadataActorID,
	}

	result := metadataIDsDump{}
	if includeMetrics {
		metrics, err := getMetricIDNameList(&client, selector)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "failed to collect metrics: %v\n", err)
			return 1
		}
		if len(sortedIDs) > 0 {
			reportMissingIDs("metric", filterIDsBySelector(sortedIDs, selector), metrics)
		}
		result.Metrics = metrics
	}
	if includeMappings {
		mappings, err := getMappingIDNameList(&client, selector, sortedIDs, argv.metadataDumpBatchSize)
		if err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "failed to collect mappings: %v\n", err)
			return 1
		}
		if len(sortedIDs) > 0 {
			reportMissingIDs("mapping", filterIDsBySelector(sortedIDs, selector), mappings)
		}
		result.Mappings = mappings
	}

	payload, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "failed to serialize result: %v\n", err)
		return 1
	}
	payload = append(payload, '\n')

	if argv.metadataDumpPrint {
		if _, err = os.Stdout.Write(payload); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "failed to write result to stdout: %v\n", err)
			return 1
		}
		return 0
	}
	if strings.TrimSpace(argv.metadataDumpOutput) == "" {
		argv.metadataDumpOutput = "metadata_ids.json"
	}

	if err = os.WriteFile(argv.metadataDumpOutput, payload, 0o644); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "failed to write result file %q: %v\n", argv.metadataDumpOutput, err)
		return 1
	}
	log.Printf("saved metadata id/name dump to %q (metrics=%d, mappings=%d)", argv.metadataDumpOutput, len(result.Metrics), len(result.Mappings))
	return 0
}

func parseMetadataDumpWhat(s string) (bool, bool, error) {
	normalized := strings.ToLower(strings.TrimSpace(s))
	switch normalized {
	case "", "all", "both":
		return true, true, nil
	case "metric", "metrics":
		return true, false, nil
	case "mapping", "mappings":
		return false, true, nil
	default:
		return false, false, fmt.Errorf("unsupported --what %q (expected one of: all, metrics, mappings)", s)
	}
}

func parseMetadataIDSelector(idsCSV string, from int32, to int32) (metadataIDSelector, []int32, error) {
	if from > to {
		return metadataIDSelector{}, nil, fmt.Errorf("invalid id range: id-from (%d) is greater than id-to (%d)", from, to)
	}
	ids, err := parseIDList(idsCSV)
	if err != nil {
		return metadataIDSelector{}, nil, err
	}
	idSet := make(map[int32]struct{}, len(ids))
	for _, id := range ids {
		idSet[id] = struct{}{}
	}
	return metadataIDSelector{ids: idSet, from: from, to: to}, ids, nil
}

func parseIDList(idsCSV string) ([]int32, error) {
	if strings.TrimSpace(idsCSV) == "" {
		return nil, nil
	}
	parts := strings.Split(idsCSV, ",")
	ids := make([]int32, 0, len(parts))
	unique := make(map[int32]struct{}, len(parts))
	for _, raw := range parts {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return nil, fmt.Errorf("invalid --ids value %q: empty id entry", idsCSV)
		}
		parsed, err := strconv.ParseInt(trimmed, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("invalid id %q in --ids: %w", trimmed, err)
		}
		id := int32(parsed)
		if _, exists := unique[id]; exists {
			continue
		}
		unique[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func getMetricIDNameList(client *tlmetadata.Client, selector metadataIDSelector) ([]metadataIDName, error) {
	loader := metajournal.NewMetricMetaLoader(client, metajournal.DefaultMetaTimeout)
	storage := metajournal.MakeMetricsStorage(nil)
	lastVersion := int64(0)

	for {
		ctx, cancel := context.WithTimeout(context.Background(), metadataDumpRequestTimeout)
		events, currentVersion, err := loader.LoadJournal(ctx, lastVersion, true)
		cancel()
		if err != nil {
			return nil, err
		}
		if len(events) == 0 {
			break
		}
		storage.ApplyEvent(events)
		if currentVersion <= lastVersion {
			break
		}
		lastVersion = currentVersion
	}

	metricsByID := make(map[int32]string)
	for _, metric := range storage.GetMetaMetricList(true) {
		if !selector.match(metric.MetricID) {
			continue
		}
		metricsByID[metric.MetricID] = metric.Name
	}
	for metricID, metric := range format.BuiltinMetrics {
		if !selector.match(metricID) {
			continue
		}
		if _, exists := metricsByID[metricID]; exists {
			continue
		}
		metricsByID[metricID] = metric.Name
	}

	res := make([]metadataIDName, 0, len(metricsByID))
	for metricID, metricName := range metricsByID {
		res = append(res, metadataIDName{ID: metricID, Name: metricName})
	}
	slices.SortFunc(res, func(a, b metadataIDName) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return res, nil
}

func getMappingIDNameList(client *tlmetadata.Client, selector metadataIDSelector, sortedIDs []int32, batchSize int) ([]metadataIDName, error) {
	if len(sortedIDs) > 0 {
		res := make([]metadataIDName, 0, len(sortedIDs))
		for _, mappingID := range sortedIDs {
			if !selector.match(mappingID) {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), metadataDumpRequestTimeout)
			req := tlmetadata.GetInvertMapping{Id: mappingID}
			resp := tlmetadata.GetInvertMappingResponse{}
			err := client.GetInvertMapping(ctx, req, nil, &resp)
			cancel()
			if err != nil {
				return nil, fmt.Errorf("getInvertMapping(%d): %w", mappingID, err)
			}
			if r, ok := resp.AsGetInvertMappingResponse(); ok {
				res = append(res, metadataIDName{ID: mappingID, Name: r.Key})
			}
		}
		return res, nil
	}

	cursor := selector.from
	if cursor != -(1 << 31) {
		cursor--
	}

	res := make([]metadataIDName, 0)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), metadataDumpRequestTimeout)
		req := tlmetadata.GetNewMappings{From: cursor, Limit: int32(batchSize)}
		req.SetReturnIfEmpty(true)
		resp := tlmetadata.GetNewMappingsResponse{}
		err := client.GetNewMappings(ctx, req, nil, &resp)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("getNewMappings(from=%d, limit=%d): %w", cursor, batchSize, err)
		}
		if len(resp.Pairs) == 0 {
			break
		}

		stop := false
		for _, pair := range resp.Pairs {
			if pair.Value > selector.to {
				stop = true
				break
			}
			if !selector.match(pair.Value) {
				continue
			}
			res = append(res, metadataIDName{ID: pair.Value, Name: pair.Str})
		}
		if stop {
			break
		}

		nextCursor := resp.Pairs[len(resp.Pairs)-1].Value
		if nextCursor <= cursor {
			break
		}
		cursor = nextCursor
		if cursor >= selector.to {
			break
		}
	}

	return res, nil
}

func filterIDsBySelector(ids []int32, selector metadataIDSelector) []int32 {
	if len(ids) == 0 {
		return nil
	}
	filtered := make([]int32, 0, len(ids))
	for _, id := range ids {
		if selector.match(id) {
			filtered = append(filtered, id)
		}
	}
	return filtered
}

func reportMissingIDs(kind string, requested []int32, found []metadataIDName) {
	foundSet := make(map[int32]struct{}, len(found))
	for _, item := range found {
		foundSet[item.ID] = struct{}{}
	}
	for _, id := range requested {
		if _, ok := foundSet[id]; ok {
			continue
		}
		_, _ = fmt.Fprintf(os.Stderr, "warning: %s id %d not found\n", kind, id)
	}
}

func clearMappingDeletionCandidates() int {
	client := tlmetadata.Client{
		Client: rpc.NewClient(
			// rpc.ClientWithProtocolVersion(rpc.LatestProtocolVersion),
			rpc.ClientWithCryptoKey(readAESPwd()),
			rpc.ClientWithTrustedSubnetGroups(argv.trustedSubnetGroupsFlag.GetOrDefault(rpc.SplitSubnetsString(build.TrustedSubnetGroups(""))))),
		Network: argv.metadataNet,
		Address: argv.metadataAddr,
		ActorID: argv.metadataActorID,
	}

	offset := int32(argv.deleteMappingsOffset)
	totalLimit := int32(argv.deleteMappingsLimit)
	batchSize := int32(argv.deleteMappingsBatchSize)
	lastDeletionIndex := offset + totalLimit // NOTE: exclusive

	log.Printf("starting deletion of up to %d mappings in batches of %d, starting from index %d", totalLimit, batchSize, offset)

	for start := offset; start < lastDeletionIndex; start += batchSize {
		args := tlmetadata.DeleteMappingCandidates{
			Offset: start,
			Limit:  batchSize,
		}
		ctx := context.Background()
		resp := tlmetadata.DeleteMappingCandidatesResponse{}
		log.Printf("deleting mappings from index %d/%d", start, lastDeletionIndex)
		err := client.DeleteMappingCandidates(ctx, args, nil, &resp)

		if err != nil {
			log.Fatal(err)
			return 1
		}
		log.Printf("deleted %d present mappings from values %v to %v", resp.CountBeforeDeletion, resp.From, resp.To)
	}

	log.Printf("Done.")

	return 0
}
