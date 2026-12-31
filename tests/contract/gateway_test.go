package contract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func startProcess(t *testing.T, binary, config, addr string) string {
	t.Helper()
	dir := t.TempDir()
	configPath := filepath.Join(dir, "app.yaml")
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	logs := filepath.Join(dir, "process.log")
	logFile, err := os.Create(logs)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.Command(binary)
	if config != "" {
		cmd.Args = append(cmd.Args, "-f", configPath)
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	})
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			return logs
		}
		select {
		case <-done:
			output, _ := os.ReadFile(logs)
			t.Fatalf("process exited before listening on %s:\n%s", addr, output)
		case <-time.After(20 * time.Millisecond):
		}
	}
	output, _ := os.ReadFile(logs)
	t.Fatalf("process did not listen on %s:\n%s", addr, output)
	return ""
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

func TestUserGateway(t *testing.T) {
	mysqlAddr, redisAddr := os.Getenv("HMDP_CONTRACT_MYSQL_ADDR"), os.Getenv("HMDP_CONTRACT_REDIS_ADDR")
	if mysqlAddr == "" || redisAddr == "" {
		t.Skip("run scripts/user-gateway-smoke.sh for isolated MySQL and Redis")
	}
	ctx := t.Context()
	netClient := &http.Client{Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	t.Cleanup(netClient.CloseIdleConnections)
	cache := redis.NewClient(&redis.Options{Addr: redisAddr})
	t.Cleanup(func() { _ = cache.Close() })
	if err := cache.Do(ctx, "ACL", "SETUSER", "contract-gateway", "reset", "on", ">contract-gateway-secret", "+hello", "+client|setinfo",
		"(~login:token:* +eval +evalsha +hmget +pttl +pexpire)",
		"(~traffic:limit:auth_code_ip:* +eval +evalsha +get +incr +ttl +expire)").Err(); err != nil {
		t.Fatal(err)
	}

	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	binaries := t.TempDir()
	for _, build := range []struct{ name, pkg string }{
		{"gateway", "./app/gateway/api"}, {"user", "./app/user/rpc"}, {"legacy", "./cmd/api"},
	} {
		cmd := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(binaries, build.name), build.pkg)
		cmd.Dir = root
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", build.name, err, output)
		}
	}
	const callerToken = "contract-credential-loopback-only-20261208"
	const phone = "13900000138"
	rpcAddr, legacyAddr := freeAddress(t), freeAddress(t)
	userYAML := fmt.Sprintf(`Name: user.rpc
Mode: test
ListenOn: %s
DevCodes: true
Health: false
CallerToken: %s
DevServer:
  Enabled: false
MySQL:
  Addr: %s
  User: hmdp
  Database: hmdp_user_smoke
StoreRedis:
  Addr: %s
`, rpcAddr, callerToken, mysqlAddr, redisAddr)
	userLogs := startProcess(t, filepath.Join(binaries, "user"), userYAML, rpcAddr)
	legacy := startLegacy(t, filepath.Join(binaries, "legacy"), legacyAddr, mysqlAddr, redisAddr)
	gateway1, gatewayLogs := startUserGateway(t, filepath.Join(binaries, "gateway"), rpcAddr, legacyAddr, redisAddr, callerToken, 4)
	gateway2, _ := startUserGateway(t, filepath.Join(binaries, "gateway"), rpcAddr, legacyAddr, redisAddr, callerToken, 4)

	// A Redis account limited to session refresh and the IP quota cannot mint a session.
	limited := redis.NewClient(&redis.Options{Addr: redisAddr, Username: "contract-gateway", Password: "contract-gateway-secret"})
	t.Cleanup(func() { _ = limited.Close() })
	redisOK(t, limited.Do(ctx, "HELLO", "3").Err())
	if err := limited.HSet(ctx, "login:token:forged", "id", 42).Err(); err == nil || !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("restricted Redis account can mint session or did not authenticate: %v", err)
	}

	call := func(endpoint, method, path, token, payload string, wantStatus int, wantBody string) result {
		t.Helper()
		got := request(t, netClient, endpoint, method, path, token, payload)
		if got.status != wantStatus || (wantBody != "" && !sameJSON(got.body, []byte(wantBody))) {
			t.Fatalf("%s %s: status=%d body=%s, want %d %s", method, path, got.status, got.body, wantStatus, wantBody)
		}
		return got
	}
	codePath := "/user/code?phone=" + phone
	login := "/user/login"
	me, sign, count := "/user/me", "/user/sign", "/user/sign/count"
	const okBody = `{"success":true}`
	const unauthorized = `{"success":false,"errorMsg":"valid session required"}`
	call(gateway1, "GET", me, "", "", 401, unauthorized)
	call(gateway1, "POST", login, "", "{", 400, `{"success":false,"errorMsg":"phone and six-digit code are required"}`)
	call(gateway1, "POST", "/user/code?phone=invalid", "", "", 400, `{"success":false,"errorMsg":"invalid phone number"}`)
	call(gateway1, "POST", codePath, "", "", 200, okBody)
	cooldown := call(gateway2, "POST", codePath, "", "", 429, `{"success":false,"errorMsg":"wait before requesting another verification code"}`)
	if cooldown.headers.Get("Retry-After") != "30" {
		t.Fatal("missing 30-second code cooldown")
	}
	call(gateway2, "POST", codePath, "", "", 429, "")
	quota := call(gateway1, "POST", codePath, "", "", 429, `{"success":false,"errorMsg":"request quota exceeded"}`)
	if quota.headers.Get("Retry-After") == "" {
		t.Fatal("missing IP quota Retry-After")
	}
	code, err := cache.HGet(ctx, "login:code:{"+phone+"}", "code").Result()
	redisOK(t, err)
	wrongCode := "000000"
	if code == wrongCode {
		wrongCode = "111111"
	}
	loginBody := func(value string) string { return fmt.Sprintf(`{"phone":%q,"code":%q}`, phone, value) }
	call(gateway2, "POST", login, "", loginBody(wrongCode), 401, `{"success":false,"errorMsg":"invalid or expired verification code"}`)
	loggedIn := call(gateway2, "POST", login, "", loginBody(code), 200, "")
	if loggedIn.headers.Get("Cache-Control") != "no-store" {
		t.Fatal("login must set Cache-Control")
	}
	var session struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal(loggedIn.body, &session); err != nil || session.Data == "" {
		t.Fatal("login did not return a token")
	}
	call(gateway1, "POST", login, "", loginBody(code), 401, `{"success":false,"errorMsg":"invalid or expired verification code"}`)
	stored, err := cache.HGetAll(ctx, "login:token:"+session.Data).Result()
	redisOK(t, err)
	userID, err := strconv.ParseUint(stored["id"], 10, 64)
	if err != nil || userID == 0 || userID == 999 || stored["nickName"] == "" || stored["icon"] != "" {
		t.Fatal("unexpected verified identity")
	}
	// The shared fixture has no profile outbox. The owner response omits
	// profileVersion at zero but still includes the explicit deletion flag.
	ownerBody := fmt.Sprintf(`{"success":true,"data":{"id":%d,"nickName":%q,"icon":"","profileDeleted":false}}`, userID, stored["nickName"])
	publicBody := fmt.Sprintf(`{"success":true,"data":{"id":%d,"nickName":%q,"icon":""}}`, userID, stored["nickName"])
	profile := call(gateway1, "GET", me, "bEaReR "+session.Data, "", 200, ownerBody)
	if profile.headers.Get("Cache-Control") != "no-store" || profile.headers.Get("X-Request-ID") == "" || profile.headers.Get("X-Request-ID") == "external-id" {
		t.Fatal("gateway request ID or me cache control missing")
	}
	idPath := "/user/" + strconv.FormatUint(userID, 10)
	call(legacy, "GET", me, session.Data, "", 200, publicBody)
	call(gateway2, "GET", idPath, session.Data, "", 200, publicBody)
	call(gateway2, "GET", "/user/987654", session.Data, "", 200, okBody)
	call(gateway2, "GET", "/user/invalid", session.Data, "", 400, `{"success":false,"errorMsg":"invalid user ID"}`)

	redisOK(t, cache.Expire(ctx, "login:token:"+session.Data, 2*time.Minute).Err())
	call(gateway2, "GET", me, session.Data, "", 200, ownerBody)
	ttl, err := cache.TTL(ctx, "login:token:"+session.Data).Result()
	redisOK(t, err)
	if ttl < 29*time.Minute {
		t.Fatalf("managed session wasn't renewed: %s", ttl)
	}
	redisOK(t, cache.HSet(ctx, "login:token:pre-migration", "id", userID).Err())
	call(legacy, "GET", me, "pre-migration", "", 200, fmt.Sprintf(`{"success":true,"data":{"id":%d,"nickName":"","icon":""}}`, userID))
	call(gateway2, "GET", me, "pre-migration", "", 200, ownerBody)
	got, err := cache.TTL(ctx, "login:token:pre-migration").Result()
	redisOK(t, err)
	if got != -1 {
		t.Fatalf("legacy TTL changed: %s", got)
	}
	call(gateway1, "GET", count, session.Data, "", 200, `{"success":true,"data":0}`)
	call(gateway1, "POST", sign, session.Data, "", 200, okBody)
	call(gateway2, "POST", sign, session.Data, "", 200, okBody)
	call(gateway2, "GET", count, session.Data, "", 200, `{"success":true,"data":1}`)
	call(legacy, "GET", count, session.Data, "", 200, `{"success":true,"data":1}`)

	for _, tc := range []struct{ method, path, token, payload string }{
		{"GET", "/health/ready", "", ""},
		{"GET", "/shop/of/type?typeId=1&current=1", "", ""},
		{"GET", "/blog/1", "", ""},
		{"GET", "/blog/1", "invalid-token", ""},
		{"GET", "/blog/1", session.Data, ""},
		{"POST", "/blog", session.Data, `{"shopId":1,"title":"","content":""}`},
		{"POST", "/media/images", session.Data, ""},
		{"PUT", "/user/me", session.Data, ""},
		{"GET", "/user/me/", session.Data, ""},
		{"GET", "/not-a-route", "", ""},
	} {
		direct := request(t, netClient, legacy, tc.method, tc.path, tc.token, tc.payload)
		via := request(t, netClient, gateway1, tc.method, tc.path, tc.token, tc.payload)
		if direct.status != via.status || !sameJSON(direct.body, via.body) || direct.headers.Get("Location") != via.headers.Get("Location") {
			t.Fatalf("proxy mismatch %s %s: legacy=%d %s via=%d %s", tc.method, tc.path, direct.status, direct.body, via.status, via.body)
		}
	}
	oversized := strings.Repeat("x", 6<<20)
	directUpload := request(t, netClient, legacy, "POST", "/media/images", "", oversized)
	gatewayUpload := request(t, netClient, gateway1, "POST", "/media/images", "", oversized)
	if directUpload.status != http.StatusUnauthorized || gatewayUpload.status != directUpload.status || !sameJSON(directUpload.body, gatewayUpload.body) {
		t.Fatalf("oversized anonymous upload: legacy=%d %s gateway=%d %s", directUpload.status, directUpload.body, gatewayUpload.status, gatewayUpload.body)
	}
	visit := call(gateway1, "GET", "/shop/1", "", "", 200, "")
	if !strings.Contains(visit.headers.Get("Set-Cookie"), "hmdp_visitor=") {
		t.Fatal("visitor cookie did not cross the proxy")
	}

	conn, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	rpc := userpb.NewUserClient(conn)
	_, err = rpc.Sign(metadata.AppendToOutgoingContext(ctx, auth.UserIDMetadata, "999"), &userpb.Empty{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("direct spoofing returned %v", err)
	}
	_, err = rpc.Sign(metadata.AppendToOutgoingContext(ctx, auth.CallerTokenMetadata, callerToken), &userpb.Empty{})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing user identity returned %v", err)
	}

	call(gateway1, "POST", "/user/logout", session.Data, "", 200, okBody)
	call(gateway2, "GET", me, session.Data, "", 401, unauthorized)
	call(legacy, "GET", me, session.Data, "", 401, unauthorized)
	badRedis, _ := startUserGateway(t, filepath.Join(binaries, "gateway"), rpcAddr, legacyAddr, freeAddress(t), callerToken, 4)
	call(badRedis, "GET", me, "pre-migration", "", 503, `{"success":false,"errorMsg":"user service temporarily unavailable"}`)
	badRPC, _ := startUserGateway(t, filepath.Join(binaries, "gateway"), freeAddress(t), legacyAddr, redisAddr, callerToken, 4)
	call(badRPC, "GET", idPath, "pre-migration", "", 503, `{"success":false,"errorMsg":"user service temporarily unavailable"}`)
	for _, logfile := range []string{userLogs, gatewayLogs} {
		data, err := os.ReadFile(logfile)
		if err != nil {
			t.Fatal(err)
		}
		for field, secret := range map[string]string{
			"phone": phone, "session token": session.Data, "caller credential": callerToken,
		} {
			if bytes.Contains(data, []byte(secret)) {
				t.Fatalf("sensitive field %s appeared in logs for %s", field, filepath.Dir(logfile))
			}
		}
	}
}

func redisOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type result struct {
	status  int
	body    []byte
	headers http.Header
}

func request(t *testing.T, client *http.Client, endpoint, method, path, token, payload string) result {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, endpoint+path, strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	if payload != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("X-Request-ID", "external-id")
	req.Header.Set(auth.UserIDMetadata, "999")
	req.Header.Set(auth.CallerTokenMetadata, "forged")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return result{resp.StatusCode, body, resp.Header}
}

func sameJSON(a, b []byte) bool {
	var left, right bytes.Buffer
	if json.Compact(&left, a) != nil || json.Compact(&right, b) != nil {
		return bytes.Equal(a, b)
	}
	return bytes.Equal(left.Bytes(), right.Bytes())
}

func startUserGateway(t *testing.T, binary, rpcAddr, legacyAddr, redisAddr, callerToken string, limit int) (string, string) {
	t.Helper()
	addr := freeAddress(t)
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	conf := fmt.Sprintf(`Name: gateway-api
Mode: test
Host: 127.0.0.1
Port: %s
Timeout: 7000
CallerToken: %s
LegacyAPI: http://%s
MediaLocal: true
AuthCodeIPLimit: %d
DevServer:
  Enabled: false
Redis:
  Addr: %s
  Username: contract-gateway
  Password: contract-gateway-secret
UserRPC:
  Endpoints: [%s]
  NonBlock: true
  Timeout: 3000
`, port, callerToken, legacyAddr, limit, redisAddr, rpcAddr)
	return "http://" + addr, startProcess(t, binary, conf, addr)
}

func startLegacy(t *testing.T, binary, addr, mysqlAddr, redisAddr string) string {
	t.Helper()
	for key, val := range map[string]string{
		"HTTP_ADDR": addr, "MYSQL_ADDR": mysqlAddr, "MYSQL_USER": "hmdp", "MYSQL_DATABASE": "hmdp_user_smoke",
		"MYSQL_PASSWORD": "", "REDIS_ADDR": redisAddr, "REDIS_PASSWORD": "", "REDIS_SENTINEL_ADDRS": "",
		"OBSERVABILITY_ADDR": "", "SECKILL_REDIS_CLUSTER_ADDRS": "", "SOCIAL_NOTIFICATION_REDIS_ADDR": "", "MEDIA_S3_ENDPOINT": "",
	} {
		t.Setenv(key, val)
	}
	startProcess(t, binary, "", addr)
	return "http://" + addr
}
