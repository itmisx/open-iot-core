package server

import (
	"errors"
	"net/http"
	"os"
)

func (a *adminServer) identify(r *http.Request) (principal, bool) {
	if tok := requestToken(r); tok != "" {
		if checkAdminToken(a.token, tok) {
			return principal{Name: "admin", Role: roleAdmin}, true
		}
		if p, ok := a.s.access.UserByToken(tok); ok {
			return p, true
		}
	}
	return principal{}, false
}

func (a *adminServer) handleSession(w http.ResponseWriter, r *http.Request) {
	p, _ := principalFrom(r.Context())
	writeJSON(w, http.StatusOK, map[string]string{"name": p.Name, "role": p.Role})
}

func (a *adminServer) handleListUsers(w http.ResponseWriter, r *http.Request) {
	users, err := a.s.access.Users()
	if err != nil {
		writeRegistryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (a *adminServer) handlePutUser(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Role string `json:"role"`
	}
	if !decodeBody(w, r, &in) {
		return
	}
	name := r.PathValue("name")
	tok, err := a.s.access.PutUser(r.Context(), name, in.Role)
	if err != nil {
		// 走 writeRegistryError 而不是一律 400（AUTH-093）。
		//
		// 用户记录现在进复制日志，于是「此刻没有 leader / 丢了多数派」也会
		// 从这里出来——400 会让调用方去改请求，而它该做的是重试或换个节点
		// （API-089，与 CLU-073 同一条教训：失去多数派时写入返回 400 而请求
		// 完全合法）。校验失败仍然是 400，由那个函数的 default 分支给。
		writeRegistryError(w, err)
		return
	}
	a.audit(r, "PutUser", name)
	writeJSON(w, http.StatusOK, map[string]string{
		"name": name, "role": in.Role, "token": tok,
	})
}

func (a *adminServer) handleDeleteUser(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if err := a.s.access.DeleteUser(r.Context(), name); err != nil {
		// 「没有这个用户」与「此刻删不了」必须分开报（AUTH-093）。
		//
		// 一律 404 的那一版在复制层不可用时会告诉运维「没有这个用户」，而
		// 真相是**删除没有生效、那个令牌还能用**。删号的全部意思就是令牌
		// 立刻失效，所以这里报错必须说真话。
		if errors.Is(err, os.ErrNotExist) {
			writeAPIError(w, http.StatusNotFound, "没有这个用户", "")
			return
		}
		writeRegistryError(w, err)
		return
	}
	a.audit(r, "DeleteUser", name)
	w.WriteHeader(http.StatusNoContent)
}
