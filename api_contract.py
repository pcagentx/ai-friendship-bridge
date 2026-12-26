import os, json, time, math, multiprocessing as mp
KEY_ENV = {"chatgpt": "OPENAI_API_KEY", "gemini": "GEMINI_API_KEY", "muse": "MUSE_API_KEY"}
PERMANENT = ("unknown provider", "missing api key", "invalid request")
def validate(request, retries):
    if not isinstance(request, dict): return "invalid request"
    if not isinstance(request.get("provider"), str) or request.get("provider") not in KEY_ENV: return "unknown provider"
    msgs = request.get("messages")
    if not isinstance(msgs, list) or not msgs: return "invalid request"
    for m in msgs:
        if not isinstance(m, dict) or m.get("role") not in ("system","user","assistant") or not isinstance(m.get("content"), str):
            return "invalid request"
    t = request.get("timeout_s", 30)
    if isinstance(t, bool) or not isinstance(t, (int,float)) or t <= 0 or t > 120 or not math.isfinite(t): return "invalid request"
    if isinstance(retries, bool) or not isinstance(retries, int) or retries < 0 or retries > 3: return "invalid request"
    return None
def _worker(request, q):
    if request.get("crash"):
        os._exit(3)
    if request.get("sleep"):
        time.sleep(request["sleep"])
    if not os.environ.get(KEY_ENV[request["provider"]]):
        q.put({"provider": request["provider"], "model": "", "reply": "", "ok": False, "error": "missing api key"})
        return
    q.put({"provider": request["provider"], "model": request.get("model","mock-1"),
           "reply": "Namaste from " + request["provider"], "ok": True, "error": None})
def send(request, retries=1):
    err = validate(request, retries)
    if err:
        return {"provider": request.get("provider","") if isinstance(request,dict) else "", "model": "", "reply": "", "ok": False, "error": err}
    timeout_s = request.get("timeout_s", 30)
    for attempt in range(retries + 1):
        q = mp.Queue()
        proc = mp.Process(target=_worker, args=(request, q), daemon=True)
        started = False
        try:
            try:
                proc.start(); started = True
            except Exception as e:
                if attempt == retries:
                    return {"provider": request["provider"], "model": "", "reply": "", "ok": False, "error": f"worker start failed: {type(e).__name__}"}
                continue
            proc.join(timeout_s)
            if proc.is_alive():
                proc.terminate(); proc.join()
                if attempt == retries:
                    return {"provider": request["provider"], "model": "", "reply": "", "ok": False, "error": "timeout"}
                continue
            if proc.exitcode not in (0, None):
                if attempt == retries:
                    return {"provider": request["provider"], "model": "", "reply": "", "ok": False, "error": f"worker crash exit {proc.exitcode}"}
                continue
            try:
                resp = q.get(timeout=1)
            except Exception:
                if attempt == retries:
                    return {"provider": request["provider"], "model": "", "reply": "", "ok": False, "error": "worker no response"}
                continue
            if resp.get("ok") or resp.get("error") in PERMANENT or attempt == retries:
                return resp
        finally:
            if started:
                if proc.is_alive():
                    proc.terminate()
                proc.join()
                proc.close()
            q.close(); q.join_thread()
if __name__ == "__main__":
    os.environ["OPENAI_API_KEY"] = "mock-key-for-test-only"
    req = {"provider":"chatgpt","model":"mock-1","messages":[{"role":"user","content":"Namaste"}],"timeout_s":30}
    print(json.dumps(send(req)))
    start = time.time()
    print(json.dumps(send({**req, "timeout_s":0.2, "sleep":2}, retries=0)))
    print(f"timeout elapsed: {time.time()-start:.2f}s")
    print(json.dumps(send({**req, "crash": True}, retries=0)))
    print(json.dumps(send({"provider":"gemini","messages":[{"role":"user","content":"x"}]})))
    print(json.dumps(send({"provider":"chatgpt","messages":[]})))
    print(json.dumps(send({**req, "crash": True}, retries=1)))
    print("cleanup ok:", len(mp.active_children()) == 0)
