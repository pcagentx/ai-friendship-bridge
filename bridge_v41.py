import sqlite3, hashlib, json, re, os, tempfile
from datetime import datetime, timezone
GENESIS="0"*64
AUTHORS={"mukesh":"founder","muse":None,"chatgpt":None,"gemini":None}
ROLES={"founder","collaborator","reviewer"}
TARGETS={"mukesh","muse","chatgpt","gemini","all"}
MSG_RE=re.compile(r"^msg-[0-9a-f]{8}-[0-9]{4}$")
def payload_hash(p): return hashlib.sha256(p.encode()).hexdigest()
def chain_hash(prev,mid,ph): return hashlib.sha256(f"{prev}|{mid}|{ph}".encode()).hexdigest()
def validate(env):
    req={"schema_version","msg_id","parent_id","author","role","target","ts","approval_id","payload","payload_sha256"}
    if not isinstance(env,dict) or set(env)!=req: return "invalid fields"
    if env["schema_version"]!="1.0": return "invalid schema_version"
    if not isinstance(env["msg_id"],str) or not MSG_RE.match(env["msg_id"]): return "invalid msg_id"
    if env["parent_id"] is not None and (not isinstance(env["parent_id"],str) or not MSG_RE.match(env["parent_id"])): return "invalid parent_id"
    if env["author"] not in AUTHORS: return "invalid author"
    if env["role"] not in ROLES: return "invalid role"
    if env["author"]=="mukesh" and env["role"]!="founder": return "invalid author-role"
    if env["author"]!="mukesh" and env["role"]=="founder": return "invalid author-role"
    if env["target"] not in TARGETS: return "invalid target"
    try:
        dt=datetime.strptime(env["ts"],"%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except Exception: return "invalid ts"
    if env["approval_id"] is not None and not isinstance(env["approval_id"],str): return "invalid approval_id"
    if not isinstance(env["payload"],str) or len(env["payload"])>20000: return "invalid payload"
    if env["payload_sha256"]!=payload_hash(env["payload"]): return "hash mismatch"
    return None
def make_env(msg_id,author,role,target,payload,parent_id=None,approval_id=None,ts=None):
    return {"schema_version":"1.0","msg_id":msg_id,"parent_id":parent_id,"author":author,"role":role,
    "target":target,"ts":ts or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "approval_id":approval_id,"payload":payload,"payload_sha256":payload_hash(payload)}
def init_db(path):
    con=sqlite3.connect(path)
    try:
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("""CREATE TABLE IF NOT EXISTS messages(
        msg_id TEXT PRIMARY KEY,parent_id TEXT,schema_version TEXT,author TEXT,role TEXT,target TEXT,
        ts TEXT,approval_id TEXT,payload TEXT,payload_sha256 TEXT,prev_hash TEXT,chain_hash TEXT)""")
        con.execute("CREATE TRIGGER IF NOT EXISTS no_update BEFORE UPDATE ON messages BEGIN SELECT RAISE(ABORT,'append-only'); END")
        con.execute("CREATE TRIGGER IF NOT EXISTS no_delete BEFORE DELETE ON messages BEGIN SELECT RAISE(ABORT,'append-only'); END")
        con.commit(); return con
    except Exception:
        con.close(); raise
def insert(con,env):
    err=validate(env)
    if err: return False,err
    try:
        con.execute("BEGIN IMMEDIATE")
        row=con.execute("SELECT chain_hash FROM messages ORDER BY rowid DESC LIMIT 1").fetchone()
        prev=row[0] if row else GENESIS
        ch=chain_hash(prev,env["msg_id"],env["payload_sha256"])
        con.execute("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (env["msg_id"],env["parent_id"],env["schema_version"],env["author"],env["role"],env["target"],
         env["ts"],env["approval_id"],env["payload"],env["payload_sha256"],prev,ch))
        con.commit(); return True,ch
    except sqlite3.IntegrityError:
        con.rollback(); return False,"duplicate msg_id"
    except Exception:
        con.rollback(); raise
def verify(con,min_messages=0):
    rows=con.execute("SELECT msg_id,payload,payload_sha256,prev_hash,chain_hash FROM messages ORDER BY rowid").fetchall()
    if len(rows)<min_messages: return False
    prev=GENESIS
    for mid,payload,ph,stored_prev,ch in rows:
        if payload_hash(payload)!=ph: return False
        if stored_prev!=prev: return False
        if chain_hash(prev,mid,ph)!=ch: return False
        prev=ch
    return True
def checkpoint(con,path):
    rows=con.execute("SELECT msg_id,chain_hash FROM messages ORDER BY rowid").fetchall()
    data={"count":len(rows),"head":rows[-1][1] if rows else GENESIS,
          "checkpoint_sha256":hashlib.sha256(json.dumps(rows).encode()).hexdigest()}
    with open(path,"w") as f: json.dump(data,f,indent=2)
    return data
if __name__=="__main__":
    with tempfile.TemporaryDirectory() as d:
        con=init_db(os.path.join(d,"ledger.db"))
        print("journal_mode:",con.execute("PRAGMA journal_mode").fetchone()[0])
        print("empty min0:",verify(con,0),"empty min1:",verify(con,1))
        e1=make_env("msg-aaaa0001-0001","mukesh","founder","all","Namaste",approval_id="mukesh-approval-v41")
        e2=make_env("msg-bbbb0002-0002","muse","collaborator","all","Dosti",parent_id=e1["msg_id"])
        print("insert1:",insert(con,e1)[0],"insert2:",insert(con,e2)[0])
        print("duplicate blocked:",insert(con,e1)==(False,"duplicate msg_id"))
        print("bad hash rejected:",insert(con,{**e2,"msg_id":"msg-cccc0003-0003","payload_sha256":"0"*64})==(False,"hash mismatch"))
        print("bad date rejected:",validate({**e2,"ts":"2026-02-30T00:00:00Z"})=="invalid ts")
        for sql in ["UPDATE messages SET payload='x'","DELETE FROM messages"]:
            try: con.execute(sql); print("append-only FAIL")
            except sqlite3.IntegrityError: con.rollback(); print("append-only blocked: True")
        print("chain valid:",verify(con,2))
        cp=checkpoint(con,os.path.join(d,"checkpoint.json")); print("checkpoint count:",cp["count"],"head ok:",len(cp["head"])==64)
        # failure injection: tamper stored hash after dropping trigger
        con.execute("DROP TRIGGER no_update"); con.execute("UPDATE messages SET payload_sha256=? WHERE msg_id=?",("0"*64,e1["msg_id"])); con.commit()
        print("tamper detected:",verify(con,2)==False)
        con.close()
