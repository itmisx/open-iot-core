package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// TestConsoleUsersLiveInControlPlane 钉住控制台用户的权威是复制的控制面
// （AUTH-093、API-130）。
//
// 这条用例替掉的是原先那条「users.json 权限是 0600」。缺口的形状是本仓库
// 反复出现过的第二个真相：管理端口由负载均衡分到各节点
// （`deploy/cluster/k8s/20-service.yaml`），而用户记录只在收到请求的那一个
// 节点的磁盘上——于是在 a 上建的用户打到 b 是 401（表现为登录时好时坏），
// 而 `DELETE /users/{name}` 也只在一个节点生效，**另外两个节点上那个令牌
// 继续可用**。
//
// 三件事在这里一起钉：预置文件被导入一次且令牌照旧能用、运行期不再写那份
// 文件、以及删掉的用户不会在重启后被导入复活。真正的跨节点判据在
// `tests/cluster/run.sh`（TST-253）——单进程证明不了「另一个节点看得到」。
func TestConsoleUsersLiveInControlPlane(t *testing.T) {
	r := newAdminRig(t, nil)

	// 预置一个用户，连同它的令牌哈希。导入要保住哈希而不是重新发令牌：
	// 升级之前拿到令牌的人，升级之后应当还能登进来。
	const seedToken = "seed-token-for-upgrade-path-0123456789"
	sum := sha256.Sum256([]byte(seedToken))
	seedPath := filepath.Join(r.dd.Root(), seedUsersFileName)
	seed, err := json.Marshal(userFile{V: 1, Users: []userRecord{{
		Name: "carol", Role: roleOperator, Hash: hex.EncodeToString(sum[:]),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(seedPath, seed, 0o600); err != nil {
		t.Fatal(err)
	}

	r.start()

	// ① 预置的用户进了控制面，而且旧令牌照旧能用。
	code, raw := r.adminReqToken(t, "GET", adminAPIPrefix+"/session", nil, seedToken)
	if code != 200 {
		t.Fatalf("预置用户的旧令牌应仍可登录，得到 %d %s", code, raw)
	}
	var who struct {
		Name string `json:"name"`
		Role string `json:"role"`
	}
	if err := json.Unmarshal(raw, &who); err != nil {
		t.Fatal(err)
	}
	if who.Name != "carol" || who.Role != roleOperator {
		t.Fatalf("预置用户的身份 = %+v", who)
	}

	// ② 运行期新建的用户也进控制面，而且**不写回那份文件**：两份来源就是
	// 两个真相，而其中一份不复制。
	code, raw = r.adminReq(t, "PUT", adminAPIPrefix+"/users/dave",
		map[string]string{"role": roleReader})
	if code != 200 {
		t.Fatalf("新建用户 = %d %s", code, raw)
	}
	users, err := r.s.reg2.ListConsoleUsers()
	if err != nil {
		t.Fatal(err)
	}
	roles := map[string]string{}
	for _, u := range users {
		roles[u.Name] = u.Role
	}
	if roles["carol"] != roleOperator || roles["dave"] != roleReader {
		t.Fatalf("控制面里的用户 = %v", roles)
	}
	after, err := os.ReadFile(seedPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(seed) {
		t.Fatalf("预置文件被运行期写过了：\n旧 %s\n新 %s", seed, after)
	}

	// ③ 删掉预置的那个用户，重启之后它不得复活。
	//
	// 这是这类「文件当预置来源」的实现最容易出的错：导入若不跳过已知的
	// 名字，每次重启都会把删掉的用户按文件里那份还原回来，而删号的全部
	// 意思就是那个令牌从此无效。
	code, raw = r.adminReq(t, "DELETE", adminAPIPrefix+"/users/carol", nil)
	if code != 204 {
		t.Fatalf("删除用户 = %d %s", code, raw)
	}
	r.stop()
	r.start()
	if code, raw := r.adminReqToken(t, "GET", adminAPIPrefix+"/session", nil,
		seedToken); code != 401 {
		t.Fatalf("删掉的预置用户在重启后复活了：%d %s", code, raw)
	}
	if _, err := r.s.reg2.ListConsoleUsers(); err != nil {
		t.Fatal(err)
	}
	if r.s.reg2.HasConsoleUser("carol") {
		t.Fatal("删掉的用户在重启后又出现在控制面里")
	}
	if !r.s.reg2.HasConsoleUser("dave") {
		t.Fatal("重启后运行期建的用户不见了")
	}
}
