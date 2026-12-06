// cellocation-bridge 把 cellocation.com 的国内 WiFi 定位库接到 geoclue。
//
// 设计要点:网络请求不在请求路径上。
//
// BSSID 到坐标的映射是长期稳定的,因此全部缓存在内存并持久化到磁盘。
// geoclue 发来查询时只读内存、本地聚类、立即返回,零网络往返。未知的
// BSSID 交给后台解析器,供下次使用;同时定时扫描周边主动预热。
//
// 这样冷启动延迟消失,geoclue 不再需要先返回一个快而错的 IP 结果,
// 上游配额也几乎不被消耗。
//
// 仅依赖标准库;后台扫描需要 nmcli(缺失时自动跳过)。
package main
 
import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)
 
// ---------------------------------------------------------------- 配置
 
const (
	listenAddr = "127.0.0.1:18080"
	upstream   = "http://api.cellocation.com:84/wifi/"
 
	// 聚类半径(米)。同一簇内的锚点视为互相印证,簇外的丢弃。
	clusterRadius = 800.0
 
	// 至少几个锚点互相印证才认为结果可信。
	minClusterSize = 2
 
	// 首次遇到陌生环境时,允许在请求路径上同步解析的 BSSID 上限与时间预算。
	// 超出部分转入后台,不阻塞响应。
	syncResolveMax    = 12
	syncResolveBudget = 2500 * time.Millisecond
 
	// 后台解析并发数与上游每日配额(单 WiFi 查询官方限额 1000 次/天)。
	resolveWorkers = 4
	dailyQuota     = 900
 
	// 主动扫描周边并预热缓存的间隔。
	prefillInterval = 5 * time.Minute
 
	// 未命中记录的保留时长。上游数据在持续补充,过期后允许重查。
	negativeTTL = 7 * 24 * time.Hour
 
	// 缓存落盘间隔。避免每个请求都写磁盘。
	flushInterval = 60 * time.Second
 
	httpTimeout = 6 * time.Second
)
 
// ---------------------------------------------------------------- 存储
 
type entry struct {
	Hit    bool      `json:"hit"`
	Lat    float64   `json:"lat,omitempty"`
	Lon    float64   `json:"lon,omitempty"`
	Radius float64   `json:"radius,omitempty"`
	Addr   string    `json:"addr,omitempty"`
	TS     time.Time `json:"ts"`
}
 
type store struct {
	mu    sync.RWMutex
	data  map[string]entry
	dirty bool
	path  string
}
 
func newStore() *store {
	dir, err := os.UserCacheDir()
	if err != nil {
		dir = os.TempDir()
	}
	return &store{
		data: make(map[string]entry, 256),
		path: filepath.Join(dir, "cellocation-bridge", "cache.json"),
	}
}
 
func (s *store) load() {
	b, err := os.ReadFile(s.path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("读取缓存失败", "err", err)
		}
		return
	}
	if err := json.Unmarshal(b, &s.data); err != nil {
		slog.Warn("缓存损坏,重新开始", "err", err)
		s.data = make(map[string]entry, 256)
	}
}
 
func (s *store) flush() {
	s.mu.Lock()
	if !s.dirty {
		s.mu.Unlock()
		return
	}
	b, err := json.Marshal(s.data)
	s.dirty = false
	s.mu.Unlock()
	if err != nil {
		slog.Error("序列化缓存失败", "err", err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		slog.Error("创建缓存目录失败", "err", err)
		return
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		slog.Error("写入缓存失败", "err", err)
		return
	}
	if err := os.Rename(tmp, s.path); err != nil {
		slog.Error("替换缓存失败", "err", err)
	}
}
 
// lookup 返回 (记录, 是否已知)。已知包含"确认未收录"的情况。
func (s *store) lookup(mac string) (entry, bool) {
	s.mu.RLock()
	e, ok := s.data[mac]
	s.mu.RUnlock()
	if !ok {
		return entry{}, false
	}
	if !e.Hit && time.Since(e.TS) > negativeTTL {
		return entry{}, false
	}
	return e, true
}
 
func (s *store) put(mac string, e entry) {
	e.TS = time.Now()
	s.mu.Lock()
	s.data[mac] = e
	s.dirty = true
	s.mu.Unlock()
}
 
func (s *store) stats() (total, hits int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, e := range s.data {
		total++
		if e.Hit {
			hits++
		}
	}
	return
}
 
// ---------------------------------------------------------------- 上游
 
// 强制直连,忽略环境变量代理。
// TUN 模式的代理工作在 IP 层,此处绕不开,仍需在代理规则中为
// api.cellocation.com 配置直连。
var client = &http.Client{
	Timeout: httpTimeout,
	Transport: &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        resolveWorkers,
		MaxIdleConnsPerHost: resolveWorkers,
		IdleConnTimeout:     90 * time.Second,
	},
}
 
// cellocation 把数值也编码成字符串,故统一按 string 接收。
type upstreamResp struct {
	Errcode json.Number `json:"errcode"`
	Lat     string      `json:"lat"`
	Lon     string      `json:"lon"`
	Radius  string      `json:"radius"`
	Address string      `json:"address"`
}
 
// quota 按自然日限制上游请求数。
type quota struct {
	mu   sync.Mutex
	day  int
	used int
}
 
func (q *quota) take() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if d := time.Now().YearDay(); d != q.day {
		q.day, q.used = d, 0
	}
	if q.used >= dailyQuota {
		return false
	}
	q.used++
	return true
}
 
func (q *quota) used_() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used
}
 
// resolver 负责所有上游查询,并保证同一 BSSID 不被并发重复查询。
type resolver struct {
	store    *store
	quota    *quota
	queue    chan string
	mu       sync.Mutex
	inFlight map[string]struct{}
}
 
func newResolver(s *store) *resolver {
	return &resolver{
		store:    s,
		quota:    &quota{},
		queue:    make(chan string, 256),
		inFlight: make(map[string]struct{}),
	}
}
 
func (r *resolver) claim(mac string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, busy := r.inFlight[mac]; busy {
		return false
	}
	r.inFlight[mac] = struct{}{}
	return true
}
 
func (r *resolver) release(mac string) {
	r.mu.Lock()
	delete(r.inFlight, mac)
	r.mu.Unlock()
}
 
// enqueue 把未知 BSSID 排入后台解析,不阻塞调用方。
func (r *resolver) enqueue(macs ...string) {
	for _, mac := range macs {
		if _, known := r.store.lookup(mac); known {
			continue
		}
		select {
		case r.queue <- mac:
		default: // 队列满则丢弃,下次扫描会再次排入
		}
	}
}
 
func (r *resolver) run(ctx context.Context) {
	var wg sync.WaitGroup
	for range resolveWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case mac := <-r.queue:
					r.fetch(ctx, mac)
				}
			}
		}()
	}
	wg.Wait()
}
 
// fetch 查询单个 BSSID 并写入缓存。
func (r *resolver) fetch(ctx context.Context, mac string) {
	if _, known := r.store.lookup(mac); known {
		return
	}
	if !r.claim(mac) {
		return
	}
	defer r.release(mac)
 
	if !r.quota.take() {
		slog.Warn("已达每日配额,跳过", "mac", mac)
		return
	}
 
	q := url.Values{
		"mac":    {mac},
		"coord":  {"wgs84"}, // geoclue 与浏览器均使用 WGS84,切勿改成 gcj02
		"output": {"json"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, upstream+"?"+q.Encode(), nil)
	if err != nil {
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		slog.Warn("上游请求失败", "mac", mac, "err", err)
		return // 瞬时故障,不写缓存
	}
	defer resp.Body.Close()
 
	var u upstreamResp
	if err := json.NewDecoder(resp.Body).Decode(&u); err != nil {
		slog.Warn("响应解析失败", "mac", mac, "err", err)
		return
	}
 
	switch code := u.Errcode.String(); code {
	case "0":
		lat, e1 := strconv.ParseFloat(u.Lat, 64)
		lon, e2 := strconv.ParseFloat(u.Lon, 64)
		if e1 != nil || e2 != nil || (lat == 0 && lon == 0) {
			r.store.put(mac, entry{Hit: false})
			return
		}
		radius, err := strconv.ParseFloat(u.Radius, 64)
		if err != nil || radius <= 0 {
			radius = 200
		}
		r.store.put(mac, entry{Hit: true, Lat: lat, Lon: lon,
			Radius: radius, Addr: u.Address})
	case "10001":
		// 确认未收录,可以缓存
		r.store.put(mac, entry{Hit: false})
	default:
		// 参数错误、限流等瞬时状况。绝不缓存——否则一次限流会毒化
		// 几十条记录,之后整个 TTL 周期都查不到这些 AP。
		slog.Warn("上游异常,不缓存", "mac", mac, "errcode", code)
	}
}
 
// resolveSync 在有限预算内同步解析若干 BSSID,用于首次进入陌生环境。
func (r *resolver) resolveSync(ctx context.Context, macs []string) {
	if len(macs) > syncResolveMax {
		macs = macs[:syncResolveMax]
	}
	ctx, cancel := context.WithTimeout(ctx, syncResolveBudget)
	defer cancel()
 
	sem := make(chan struct{}, resolveWorkers)
	var wg sync.WaitGroup
	for _, mac := range macs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			r.fetch(ctx, mac)
		}()
	}
	wg.Wait()
}
 
// ---------------------------------------------------------------- 定位
 
type accessPoint struct {
	MAC    string
	Signal *int
}
 
type anchor struct {
	Lat, Lon, Radius, Weight float64
}
 
type fix struct {
	Lat, Lon, Accuracy float64
	Anchors            int
}
 
// haversine 返回两点间距离(米)。
func haversine(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 6371000.0
	p1, p2 := lat1*math.Pi/180, lat2*math.Pi/180
	dp := (lat2 - lat1) * math.Pi / 180
	dl := (lon2 - lon1) * math.Pi / 180
	a := math.Sin(dp/2)*math.Sin(dp/2) +
		math.Cos(p1)*math.Cos(p2)*math.Sin(dl/2)*math.Sin(dl/2)
	return 2 * r * math.Asin(math.Sqrt(a))
}
 
// weight:信号越强、上游标注半径越小,权重越大。
func weight(signal *int, radius float64) float64 {
	s := 0.5
	if signal != nil {
		s = min(1.0, max(0.1, (float64(*signal)+95)/65.0))
	}
	return s / max(radius, 50.0)
}
 
// solve 纯本地计算,不涉及网络。
func solve(s *store, aps []accessPoint) (fix, bool) {
	anchors := make([]anchor, 0, 8)
	for _, ap := range aps {
		e, known := s.lookup(ap.MAC)
		if !known || !e.Hit {
			continue
		}
		anchors = append(anchors, anchor{
			Lat: e.Lat, Lon: e.Lon, Radius: e.Radius,
			Weight: weight(ap.Signal, e.Radius),
		})
	}
	if len(anchors) == 0 {
		return fix{}, false
	}
 
	// 以每个锚点为中心统计邻居,取成员最多(其次权重最大)的簇。
	// 陈旧记录(例如搬过家的自家路由器)会落单,被自动丢弃。
	var best []anchor
	var bestScore [2]float64
	for _, a := range anchors {
		members := make([]anchor, 0, len(anchors))
		var wsum float64
		for _, b := range anchors {
			if haversine(a.Lat, a.Lon, b.Lat, b.Lon) <= clusterRadius {
				members = append(members, b)
				wsum += b.Weight
			}
		}
		score := [2]float64{float64(len(members)), wsum}
		if best == nil || slices.Compare(score[:], bestScore[:]) > 0 {
			best, bestScore = members, score
		}
	}
 
	if len(best) < minClusterSize {
		return fix{}, false
	}
 
	var wsum, lat, lon float64
	for _, m := range best {
		wsum += m.Weight
		lat += m.Lat * m.Weight
		lon += m.Lon * m.Weight
	}
	lat /= wsum
	lon /= wsum
 
	var spread float64
	minRadius := math.Inf(1)
	for _, m := range best {
		spread = max(spread, haversine(lat, lon, m.Lat, m.Lon))
		minRadius = min(minRadius, m.Radius)
	}
 
	return fix{
		Lat: lat, Lon: lon,
		Accuracy: max(spread, minRadius, 50.0),
		Anchors:  len(best),
	}, true
}
 
// ---------------------------------------------------------------- 预热
 
// scanNearby 用 nmcli 读取周边 AP。nmcli 缺失或失败时返回 nil。
func scanNearby(ctx context.Context) []string {
	cmd := exec.CommandContext(ctx, "nmcli", "-t", "-f", "BSSID",
		"dev", "wifi", "list", "--rescan", "auto")
	out, err := cmd.Output()
	if err != nil {
		slog.Debug("扫描失败", "err", err)
		return nil
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	macs := make([]string, 0, len(lines))
	for _, line := range lines {
		// nmcli -t 会把 BSSID 中的冒号转义成 \:
		mac := normalizeMAC(strings.ReplaceAll(line, `\`, ""))
		if len(mac) == 17 {
			macs = append(macs, mac)
		}
	}
	return macs
}
 
// prefill 定期扫描周边并预解析未知 BSSID,使请求路径始终命中缓存。
func prefill(ctx context.Context, r *resolver) {
	tick := time.NewTicker(prefillInterval)
	defer tick.Stop()
	for {
		if macs := scanNearby(ctx); len(macs) > 0 {
			r.enqueue(macs...)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
 
// ---------------------------------------------------------------- HTTP
 
type ichnaeaReq struct {
	WifiAccessPoints []struct {
		MacAddress     string `json:"macAddress"`
		SignalStrength *int   `json:"signalStrength"`
	} `json:"wifiAccessPoints"`
}
 
func normalizeMAC(s string) string {
	out := make([]byte, 0, 17)
	for i := range len(s) {
		switch ch := s[i]; {
		case ch >= 'A' && ch <= 'F':
			out = append(out, ch+('a'-'A'))
		case (ch >= 'a' && ch <= 'f') || (ch >= '0' && ch <= '9'):
			out = append(out, ch)
		case ch == '-' || ch == ':':
			out = append(out, ':')
		}
	}
	return string(out)
}
 
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
 
func geolocate(s *store, r *resolver) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		var body ichnaeaReq
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": map[string]any{"code": 400, "message": "parseError"}})
			return
		}
 
		seen := make(map[string]bool, len(body.WifiAccessPoints))
		aps := make([]accessPoint, 0, len(body.WifiAccessPoints))
		for _, ap := range body.WifiAccessPoints {
			mac := normalizeMAC(ap.MacAddress)
			if len(mac) != 17 || seen[mac] {
				continue
			}
			seen[mac] = true
			aps = append(aps, accessPoint{MAC: mac, Signal: ap.SignalStrength})
		}
 
		// 信号强的优先,同步解析预算有限时优先照顾近处的 AP
		slices.SortFunc(aps, func(a, b accessPoint) int {
			av, bv := -99, -99
			if a.Signal != nil {
				av = *a.Signal
			}
			if b.Signal != nil {
				bv = *b.Signal
			}
			return cmp.Compare(bv, av)
		})
 
		// 快路径:纯内存计算
		f, ok := solve(s, aps)
 
		// 未知的 BSSID 交给后台,下次即可命中
		unknown := make([]string, 0, len(aps))
		for _, ap := range aps {
			if _, known := s.lookup(ap.MAC); !known {
				unknown = append(unknown, ap.MAC)
			}
		}
 
		if !ok && len(unknown) > 0 {
			// 首次进入陌生环境:在有限预算内同步补一次,避免第一次必然失败
			r.resolveSync(req.Context(), unknown)
			f, ok = solve(s, aps)
		} else if len(unknown) > 0 {
			r.enqueue(unknown...)
		}
 
		if !ok {
			slog.Info("无法定位", "AP数", len(aps), "未知", len(unknown))
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error": map[string]any{"code": 404, "message": "notFound"}})
			return
		}
 
		slog.Info("定位",
			"lat", fmt.Sprintf("%.6f", f.Lat),
			"lon", fmt.Sprintf("%.6f", f.Lon),
			"精度", fmt.Sprintf("%.0fm", f.Accuracy),
			"锚点", f.Anchors)
 
		writeJSON(w, http.StatusOK, map[string]any{
			"location": map[string]float64{
				"lat": math.Round(f.Lat*1e6) / 1e6,
				"lng": math.Round(f.Lon*1e6) / 1e6,
			},
			"accuracy": math.Round(f.Accuracy*10) / 10,
		})
	}
}
 
func main() {
	// 这是个常驻的小服务,吞吐极低而生命周期很长。让 GC 更积极并设定
	// 内存上限,可把常驻内存压到 10MB 以内,代价是可忽略的 CPU。
	debug.SetGCPercent(20)
	debug.SetMemoryLimit(32 << 20)
 
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr,
		&slog.HandlerOptions{Level: slog.LevelInfo})))
 
	s := newStore()
	s.load()
	total, hits := s.stats()
	slog.Info("缓存已加载", "总数", total, "命中", hits, "路径", s.path)
 
	ctx, stop := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM)
	defer stop()
 
	r := newResolver(s)
	go r.run(ctx)
	go prefill(ctx, r)
 
	// 定期落盘,而非每个请求都写
	go func() {
		tick := time.NewTicker(flushInterval)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				s.flush()
			}
		}
	}()
 
	mux := http.NewServeMux()
	h := geolocate(s, r)
	mux.HandleFunc("POST /v1/geolocate", h)
	mux.HandleFunc("POST /v2/geolocate", h)
	mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
		total, hits := s.stats()
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ok", "cached": total, "hits": hits,
			"quotaUsed": r.quota.used_(),
		})
	})
 
	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
 
	go func() {
		slog.Info("开始监听", "addr", "http://"+listenAddr+"/v1/geolocate")
		if err := srv.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			slog.Error("监听失败", "err", err)
			stop()
		}
	}()
 
	<-ctx.Done()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
	s.flush()
	slog.Info("已退出")
}
