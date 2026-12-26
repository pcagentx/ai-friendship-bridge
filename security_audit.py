import re, hashlib, json
SECRET_PATTERNS=[
 (re.compile(r"sk-[A-Za-z0-9_-]{16,}"),"[REDACTED_API_KEY]"),
 (re.compile(r"(?i)(api[_-]?key|password|token|secret)\s*[:=]\s*\S+"),r"\1=[REDACTED]"),
 (re.compile(r"\b\d{15,16}\b"),"[REDACTED_NUMBER]"),
 (re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+"),"[REDACTED_EMAIL]"),
]
def redact(text):
    out=text; found=0
    for pat,repl in SECRET_PATTERNS:
        out,n=pat.subn(repl,out); found+=n
    return out,found
def scan(text):
    return redact(text)[1]
def receipt(prev_hash,msg_id,author,action,approval_id=None):
    body=json.dumps({"prev":prev_hash,"msg_id":msg_id,"author":author,"action":action,"approval_id":approval_id},sort_keys=True)
    return hashlib.sha256(body.encode()).hexdigest()
def needs_approval(action):
    return action in {"send_external","spend_money","delete","share_private","api_call"}
def authorize(action,approval_id):
    if needs_approval(action) and not approval_id: return False,"approval required"
    return True,"ok"
if __name__=="__main__":
    tests=[
     ("key sk-1234567890abcdefghij end","[REDACTED_API_KEY]"),
     ("password=abc123","[REDACTED]"),
     ("mail me test@example.com","[REDACTED_EMAIL]"),
     ("normal dosti message","normal dosti message"),
    ]
    for text,expect in tests:
        out,n=redact(text); print(out,"| redactions:",n,"| ok:",expect in out)
    print("api_call without approval:",authorize("api_call",None))
    print("api_call with approval:",authorize("api_call","mukesh-1"))
    print("chat without approval:",authorize("chat",None))
    r1=receipt("0"*64,"msg-1","muse","chat"); r2=receipt(r1,"msg-2","gemini","review")
    print("receipt chain ok:",len(r1)==64 and len(r2)==64 and r1!=r2)
