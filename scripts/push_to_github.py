#!/usr/bin/env python3
"""Push sichuan_weather_brief → GitHub via REST API (2026-09-16 重写: 推送家族标准)

修复三个缺陷:
  ① base_tree 语义: 旧版传 commit sha (文档要求 tree sha), 本版改为全树重建(以本地 git 为准, 删除随本地)
  ② 二进制编码: 旧版 base64 内容却声明 encoding=utf-8 (会存坏) → 本版正确用 encoding=base64
  ③ 增量与范围: 旧版每轮 os.walk 全量重传 + 排除 scripts (自身未备份) → 本版以 git HEAD 为准
     (gitignore 自然排除 data/logs), 只传远端缺失的 blob, 无变更则跳过

守卫(与推送家族一致): 空解析 abort / 变更>150 abort / cat-file rc 校验 / blob sha 逐项校验
"""
import base64, json, os, subprocess, urllib.request, urllib.error

REPO = "wuya79/sichuan_weather_brief"
BRANCH = "master"
CWD = "/home/ubuntu/sichuan_weather_brief"
TOKEN = open("/home/ubuntu/.hermes/keys/GITHUB_TOKEN").read().strip()

def api(method, endpoint, data=None):
    url = f"https://api.github.com/repos/{REPO}/{endpoint}"
    body = json.dumps(data).encode() if data else None
    req = urllib.request.Request(url, data=body, method=method,
        headers={"Authorization": f"token {TOKEN}", "Content-Type": "application/json",
                 "User-Agent": "hermes-push/1.0"})
    try:
        resp = urllib.request.urlopen(req, timeout=120)
        return json.loads(resp.read().decode()) if resp.status != 204 else {}
    except urllib.error.HTTPError as e:
        err = e.read().decode()
        print(f"  HTTP {e.code}: {err[:300]}")
        raise

def sh(cmd):
    return subprocess.run(cmd, capture_output=True, text=True, shell=True, cwd=CWD).stdout.strip()

os.chdir(CWD)

# ── 本地: 以 git HEAD 为准 ──
rawz = subprocess.run(["git", "ls-tree", "-r", "-z", "HEAD"], capture_output=True, cwd=CWD).stdout
local_blobs, local_modes = {}, {}
for ent in rawz.split(b"\0"):
    if not ent:
        continue
    meta, _path = ent.split(b"\t", 1)
    mode, typ, sha = meta.decode().split()
    if typ == "blob":
        p = _path.decode("utf-8")
        local_blobs[p], local_modes[p] = sha, mode
print(f"Local files: {len(local_blobs)}")
# 保险: 空解析 → abort (防误写)
if not local_blobs:
    raise SystemExit("本地文件解析为空, abort")

# ── 远端: 当前树 ──
base_sha, remote_blobs = None, {}
try:
    ref = api("GET", f"git/ref/heads/{BRANCH}")
    base_sha = ref.get("object", {}).get("sha")
except Exception:
    base_sha = None
if base_sha:
    cm = api("GET", f"git/commits/{base_sha}")
    tr = api("GET", f"git/trees/{cm['tree']['sha']}?recursive=1")
    remote_blobs = {e["path"]: e["sha"] for e in tr.get("tree", []) if e.get("type") == "blob"}
print(f"Remote head={base_sha[:8] if base_sha else 'empty'} files={len(remote_blobs)}")

# ── 差异(按 blob sha 配对) ──
to_upload = {p: s for p, s in local_blobs.items() if remote_blobs.get(p) != s}
only_remote = [p for p in remote_blobs if p not in local_blobs]
print(f"需上传: {len(to_upload)} | 仅远端(将删除): {only_remote}")
if not to_upload and not only_remote:
    print("无变更, 跳过推送")
    raise SystemExit(0)
# 保险: 大变更 abort (防误写)
if len(to_upload) > 150:
    raise SystemExit(f"变更 {len(to_upload)} 超150, abort")

# ── 上传缺失 blob ──
for i, (path, sha) in enumerate(sorted(to_upload.items())):
    r = subprocess.run(["git", "cat-file", "-p", sha], capture_output=True, cwd=CWD)
    if r.returncode != 0:
        raise SystemExit(f"cat-file失败 {path}, abort")
    raw = r.stdout
    try:
        blob = api("POST", "git/blobs", {"content": raw.decode("utf-8"), "encoding": "utf-8"})
    except UnicodeDecodeError:
        blob = api("POST", "git/blobs", {"content": base64.b64encode(raw).decode(), "encoding": "base64"})
    if not blob or blob.get("sha") != sha:
        raise SystemExit(f"blob校验失败 {path}: {blob and blob.get('sha')}, abort")
    print(f"  [{i+1}/{len(to_upload)}] {path}")

# ── 全树重建 + 提交 + 移动 ref ──
tree_entries = [{"path": p, "mode": local_modes.get(p, "100644"), "type": "blob",
                 "sha": local_blobs[p]} for p in sorted(local_blobs)]
new_tree = api("POST", "git/trees", {"tree": tree_entries})
print(f"  tree={new_tree['sha'][:8]}")

msg = sh("git log --format=%B -1 HEAD")
an, ae, ad = sh("git log --format=%an -1 HEAD"), sh("git log --format=%ae -1 HEAD"), sh("git log --format=%aI -1 HEAD")
new_commit = api("POST", "git/commits", {
    "message": msg, "tree": new_tree["sha"], "parents": [base_sha] if base_sha else [],
    "author": {"name": an, "email": ae, "date": ad},
    "committer": {"name": an, "email": ae, "date": ad}})
if not new_commit or "sha" not in new_commit:
    raise SystemExit("commit 失败")
if base_sha:
    api("PATCH", f"git/refs/heads/{BRANCH}", {"sha": new_commit["sha"], "force": False})
else:
    api("POST", "git/refs", {"ref": f"refs/heads/{BRANCH}", "sha": new_commit["sha"]})
print(f"✅ 推送成功 HEAD={new_commit['sha'][:8]}")
print(f"https://github.com/{REPO}")
