package contract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/redis/go-redis/v9"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestShopDiscovery(t *testing.T) {
	mysqlAddr, redisAddr := os.Getenv("HMDP_CONTRACT_MYSQL_ADDR"), os.Getenv("HMDP_CONTRACT_REDIS_ADDR")
	etcdBinDir := os.Getenv("ETCD_BIN_DIR")
	if mysqlAddr == "" || redisAddr == "" || etcdBinDir == "" {
		t.Skip("run scripts/user-gateway-smoke.sh with ETCD_BIN_DIR")
	}
	ctx := t.Context()
	client := &http.Client{Timeout: 4 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	cache := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = cache.Close() })
	redisOK(t, cache.HSet(ctx, "login:token:shop-admin", "id", 88).Err())
	redisOK(t, cache.HSet(ctx, "login:token:shop-member", "id", 89).Err())
	const gatewayPassword = "shop-contract-redis-password"
	redisOK(t, cache.Do(ctx, "ACL", "SETUSER", "hmdp-shop-gateway", "reset", "on", ">"+gatewayPassword,
		"+hello", "+client|setinfo", "(~login:token:* +eval +evalsha +hget +hmget +pttl +pexpire)").Err())
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	for _, entry := range []struct{ name, pkg string }{{"gateway", "./app/gateway/api"}, {"shop", "./app/shop/rpc"}, {"legacy", "./cmd/api"}} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(bin, entry.name), entry.pkg)
		cmd.Dir = root
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", entry.name, err, output)
		}
	}
	etcdAddr, peerAddr := freeAddress(t), freeAddress(t)
	etcdURL, peerURL := "http://"+etcdAddr, "http://"+peerAddr
	etcd := launchTestProcess(t, filepath.Join(etcdBinDir, "etcd"), "--data-dir", filepath.Join(t.TempDir(), "data"),
		"--listen-client-urls", etcdURL, "--advertise-client-urls", etcdURL, "--listen-peer-urls", peerURL, "--initial-advertise-peer-urls", peerURL, "--initial-cluster", "default="+peerURL)
	defer etcd.command.Process.Signal(syscall.SIGCONT)
	discovery, err := clientv3.New(clientv3.Config{Endpoints: []string{etcdURL}, DialTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = discovery.Close() })
	waitUntil(t, "etcd health", func() bool {
		operation, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		_, err := discovery.Status(operation, etcdURL)
		return err == nil
	})
	const token = "shop-local-caller-token-test-fixture-20261208"
	const discoveryKey = "hmdp.shop.contract"
	first, second, legacyAddr := freeAddress(t), freeAddress(t), freeAddress(t)
	shopConfig := func(addr, mySQL string) string {
		return fmt.Sprintf(`Name: shop.rpc
Mode: test
ListenOn: %s
CallerToken: %s
AdminID: 88
Health: false
DevServer:
  Enabled: false
Etcd:
  Hosts: [%s]
  Key: %s
MySQL:
  Addr: %s
  User: hmdp
  Database: hmdp_user_smoke
StoreRedis:
  Addr: %s
`, addr, token, etcdAddr, discoveryKey, mySQL, redisAddr)
	}
	startShop := func(addr, mySQL string) testProcess {
		config := filepath.Join(t.TempDir(), "shop.yaml")
		if err := os.WriteFile(config, []byte(shopConfig(addr, mySQL)), 0600); err != nil {
			t.Fatal(err)
		}
		return launchTestProcess(t, filepath.Join(bin, "shop"), "-f", config)
	}
	waitKeys := func(addresses ...string) {
		waitUntil(t, fmt.Sprintf("etcd registrations %v", addresses), func() bool {
			operation, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
			defer cancel()
			rows, err := discovery.Get(operation, discoveryKey+"/", clientv3.WithPrefix())
			if err != nil {
				return false
			}
			var actual []string
			for _, kv := range rows.Kvs {
				actual = append(actual, string(kv.Value))
			}
			slices.Sort(actual)
			slices.Sort(addresses)
			return slices.Equal(actual, addresses)
		})
	}
	bad := startShop(freeAddress(t), freeAddress(t))
	select {
	case <-bad.done:
		logs, _ := os.ReadFile(bad.logs)
		if !containsShopText(logs, "Shop MySQL readiness") {
			t.Fatalf("unready Shop did not fail dependency probing: %s", logs)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("unready Shop did not exit")
	}
	waitKeys()
	shop1 := startShop(first, mysqlAddr)
	waitKeys(first)
	t.Setenv("SHOP_ADMIN_USER_ID", "88")
	legacy := startLegacy(t, filepath.Join(bin, "legacy"), legacyAddr, mysqlAddr, redisAddr)
	gatewayAddr := freeAddress(t)
	_, port, _ := net.SplitHostPort(gatewayAddr)
	gatewayConfig := fmt.Sprintf(`Name: gateway-api
Mode: test
Host: 127.0.0.1
Port: %s
Timeout: 7000
CallerToken: %s
LegacyAPI: http://%s
ShopAdminID: 88
DevServer:
  Enabled: false
Redis:
  Addr: %s
  Username: hmdp-shop-gateway
  Password: %s
UserRPC:
  Endpoints: [%s]
ShopRPC:
  Etcd:
    Hosts: [%s]
    Key: %s
`, port, token, legacyAddr, redisAddr, gatewayPassword, freeAddress(t), etcdAddr, discoveryKey)
	startProcess(t, filepath.Join(bin, "gateway"), gatewayConfig, gatewayAddr)
	gateway := "http://" + gatewayAddr
	url := "/shop-type/list"
	statusCode := func() int { return request(t, client, gateway, http.MethodGet, url, "", "").status }
	waitUntil(t, "Gateway discovers first Shop", func() bool { return statusCode() == 200 })
	for _, route := range []string{"/shop/1", "/shop/999999", "/shop/of/type?typeId=1&current=1", "/shop/of/type?typeId=1&afterId=0", "/shop/of/type?typeId=1&x=0&y=0", "/shop/of/type?typeId=1&x=0&y=0&afterId=0", "/shop/of/name?name=Test", "/shop/of/name?name=missing&afterId=0", url} {
		old := request(t, client, legacy, "GET", route, "", "")
		got := request(t, client, gateway, "GET", route, "", "")
		if old.status != got.status || !sameJSON(old.body, got.body) {
			t.Fatalf("contract %s: old %d %s, new %d %s", route, old.status, old.body, got.status, got.body)
		}
	}
	visit := request(t, client, gateway, "GET", "/shop/1", "", "")
	if visit.headers.Get("Set-Cookie") == "" {
		t.Fatal("missing anonymous visitor cookie")
	}
	today := time.Now().In(time.FixedZone("UTC+08", 8*60*60)).Format(time.DateOnly)
	if count := cache.PFCount(ctx, "analytics:shop:uv:"+today+":1").Val(); count == 0 {
		t.Fatal("Shop RPC did not count the visitor")
	}
	for _, token := range []string{"", "shop-member"} {
		result := request(t, client, gateway, "PUT", "/shop", token, "{")
		want := http.StatusUnauthorized
		if token != "" {
			want = http.StatusForbidden
		}
		if result.status != want {
			t.Fatalf("admin check returned %d, expected %d", result.status, want)
		}
	}
	created := request(t, client, gateway, "POST", "/shop", "shop-admin", `{"name":"New Shop","typeId":1,"address":"Test","x":0,"y":0}`)
	var response struct {
		Data uint64 `json:"data"`
	}
	if err := json.Unmarshal(created.body, &response); err != nil || created.status != 200 || response.Data == 0 {
		t.Fatalf("create shop: %d %s", created.status, created.body)
	}
	idPath := "/shop/" + strconv.FormatUint(response.Data, 10)
	before := request(t, client, gateway, "GET", idPath, "shop-admin", "")
	updated := request(t, client, gateway, "PUT", "/shop", "shop-admin", fmt.Sprintf(`{"id":%d,"name":"Renamed Shop","x":8}`, response.Data))
	if updated.status != 200 {
		t.Fatalf("update shop: %d %s", updated.status, updated.body)
	}
	after := request(t, client, gateway, "GET", idPath, "shop-admin", "")
	if before.status != 200 || after.status != 200 || before.headers.Get("Set-Cookie") != "" || !containsShopText(after.body, "Renamed Shop") {
		t.Fatalf("cache after update: %s", after.body)
	}
	uv := request(t, client, gateway, "GET", "/shop/statistics/uv?date="+today+"&shopId="+strconv.FormatUint(response.Data, 10), "shop-admin", "")
	if uv.status != 200 || !containsShopText(uv.body, `"uv":1`) {
		t.Fatalf("authenticated UV: %d %s", uv.status, uv.body)
	}
	conn, err := grpc.NewClient(first, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	shops := shoppb.NewShopClient(conn)
	rpcCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := shops.Exists(rpcCtx, &shoppb.ShopID{Id: response.Data}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Exists without trusted caller: %v", err)
	}
	rpcCtx = metadata.AppendToOutgoingContext(rpcCtx, auth.CallerTokenMetadata, token)
	for _, id := range []uint64{response.Data, 998877} {
		found, err := shops.Exists(rpcCtx, &shoppb.ShopID{Id: id})
		if err != nil || found.GetExists() != (id == response.Data) {
			t.Fatalf("Exists(%d): %v %v", id, found, err)
		}
	}
	cancel()
	if err := etcd.command.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	if got := statusCode(); got != 200 {
		t.Fatalf("existing connection during etcd pause: %d", got)
	}
	shop2 := startShop(second, mysqlAddr)
	time.Sleep(500 * time.Millisecond)
	if connected, err := net.DialTimeout("tcp", second, 100*time.Millisecond); err == nil {
		connected.Close()
		t.Fatal("new Shop listened before registering")
	}
	if err := etcd.command.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	waitKeys(first, second)
	shop1.stop(t)
	waitKeys(second)
	waitUntil(t, "Gateway switches to second Shop", func() bool { return statusCode() == 200 })
	shop2.stop(t)
	waitKeys()
	waitUntil(t, "all Shop instances unavailable", func() bool { return statusCode() == 503 })
	_ = startShop(first, mysqlAddr)
	waitKeys(first)
	waitUntil(t, "Gateway sees restored Shop", func() bool { return statusCode() == 200 })
	t.Log("etcd lease registration, warm connection during pause, delayed registration, graceful deregistration, 503 and recovery verified")
}

type testProcess struct {
	command *exec.Cmd
	done    chan struct{}
	logs    string
}

func launchTestProcess(t *testing.T, binary string, args ...string) testProcess {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "process.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	cmd := exec.Command(binary, args...)
	cmd.Stdout, cmd.Stderr = file, file
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	proc := testProcess{cmd, make(chan struct{}), file.Name()}
	go func() { defer close(proc.done); _ = cmd.Wait() }()
	t.Cleanup(func() { proc.stop(t) })
	return proc
}

func (p testProcess) stop(t *testing.T) {
	t.Helper()
	_ = p.command.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(5 * time.Second):
		_ = p.command.Process.Kill()
		<-p.done
		t.Error("process required forced shutdown")
	}
}

func waitUntil(t *testing.T, what string, check func() bool) {
	t.Helper()
	started := time.Now()
	for time.Since(started) < 15*time.Second {
		if check() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func containsShopText(data []byte, value string) bool { return bytes.Contains(data, []byte(value)) }
