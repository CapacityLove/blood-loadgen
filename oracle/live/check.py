"""Сколько запросов уходит при check --live и correlate (1.70): сервер считает сам. check.py ДВИЖОК [случай…]; EDGE — папка сервиса."""
import tempfile,time,json,os,subprocess,sys,threading,http.server,collections,re
B=os.path.abspath(sys.argv[1]); W=os.environ.get("WORK") or tempfile.mkdtemp(); os.makedirs(W,exist_ok=True)
EDGE=os.environ.get("EDGE") or os.path.join(os.path.dirname(os.environ["EDGE_CAPABILITIES"]),"..")
broken=[]
hits=collections.Counter()
class H(http.server.BaseHTTPRequestHandler):
    protocol_version="HTTP/1.1"; disable_nagle_algorithm=True
    def log_message(s,*a): pass
    def do_GET(s):
        hits[s.path.split("?")[0]]+=1
        if s.path.startswith("/hang"): return time.sleep(100)
        m=re.match(r"/hop(\d)",s.path); bad=s.path.startswith("/bad")
        to=None if not m or m[1]=="3" else "/hop%d"%(int(m[1])+1)
        s.send_response(302 if to else 503 if bad else 200)
        if to: s.send_header("location",to)
        s.send_header("content-type","application/json"); s.send_header("content-length","2"); s.end_headers(); s.wfile.write(b"{}")
class S(http.server.ThreadingHTTPServer): request_queue_size=256; daemon_threads=True
srv=S(("127.0.0.1",0),H); port=srv.server_port; threading.Thread(target=srv.serve_forever,daemon=True).start()
def st(i,path="ok",**x): return {"stepId":i,"operationPath":"{$sourceDescriptions.shop.url}#/paths/~1%s/get"%path,"successCriteria":[{"condition":"$statusCode == 200"}],**x}
def block(i,steps,**load): return {"stepId":i,"x-capacitylab-load":{**load,"steps":steps}}
def ring(): return [st("b"),st("a","bad",onFailure=[{"name":"g","type":"goto","stepId":"b"}])]
def folder(name,flows,load={}):
    d=f"{W}/{name}"; os.makedirs(d,exist_ok=True)
    open(d+"/README.md","w").write('---\ncapacitylab: "load-folder/1"\napplication: "shop.example.com"\narazzo: "shop.arazzo.yaml"\nopenapi: {kind: "none"}\nsecrets: []\n---\nx\n')
    roles={x for k in ("setup","teardown") for x in (load[k] if isinstance(load.get(k),list) else [load.get(k)])}
    main=[f for f in flows if f not in roles]
    x={"schema":"capacitylab.workload-arazzo/1","model":{"kind":"open","nominalRate":2},"mix":{f:1 for f in main},"objective":{"kind":"none"},"units":{f:{"one":"o","many":"os"} for f in main},"correlation":{"loadRunIdHeader":"x-capacitylab-load-run-id","profile":"capacitylab_target_telemetry","traceContext":"w3c"},**load}
    json.dump({"arazzo":"1.1.0","info":{"title":"shop","version":"1"},"sourceDescriptions":[{"name":"shop","url":"./a.yaml","type":"openapi"}],"workflows":[{"workflowId":k,"summary":k,"steps":v} for k,v in flows.items()],"x-capacitylab-load":x},open(d+"/shop.arazzo.yaml","w")); return d
def go(name,d,*cmd):
    # Без exec движок — внук CLI, и сигнал срока до него не доходит: так проход длился 84 с и кончался кодом 0.
    run="" if name=="wrapped" else "exec"
    for t in (1,4):
        e=f"{W}/engine{t}"; open(e,"w").write(f"#!/bin/bash\nexport LOADGEN_THREADS={t} LOADGEN_LOCK=off\n{run} {B} \"$@\"\n"); os.chmod(e,0o755); hits.clear(); t0=time.time()
        r=subprocess.run(["bun","cli/cli.ts",cmd[0],d,*cmd[1:],"--target",f"http://127.0.0.1:{port}","--engine-file",e],cwd=EDGE,capture_output=True,text=True)
        took=time.time()-t0; sent,code,told,*most=WANT[name]; late="stopped after 60 s" in r.stderr
        got=(None if sent is None else sum(hits.values()),r.returncode,"a single pass is limited to" in r.stderr)
        if got!=(sent,code,told) or late!=bool(most) or (name in VISITS)!=("workflow_visits_exhausted: step b " in r.stdout and "execution.steps.buy.b.maxVisits" in r.stdout) or most and not 60<=took<=most[0]: broken.append(name); print("DIFF",name,"потоков",t,got,round(took,1),"а нужно",WANT[name],r.stderr[-400:])
        else: print("same",name,"потоков",t,got,round(took,1),"с")
# (запросов на проводе, код возврата, сказано ли о пределе)
WANT={"during":(1000,3,True),"correlate":(1000,3,True),"repeat":(1000,3,True),"foreach":(1000,3,True),"roles":(250,5,True),"hops":(664,3,True),"back":(1000,3,True),"onfail":(1000,3,True),"goback":(1000,3,True),"list":(200,3,False),"nest":(200,3,False),"wide":(300,3,False),"usual":(302,0,False),"setupfail":(1,5,False),"setupsfail":(2,5,False),
 # Срок 60 с и две секунды на запрос в полёте; teardown идёт после срока, а висящий teardown движок обрывает сам.
 "late":(None,3,False,65),"latehang":(2,3,False,65),"lateend":(2,6,False,68),"wrapped":(None,3,False,90)}
VISITS=("list","nest","wide")
live=("check","--live")
loop=[block("l",[st("a")],during="60s")]
only=sys.argv[2:]
cases={
 "during":(folder("during",{"buy":loop}),live),
 "correlate":(folder("during",{"buy":loop}),("correlate",)),
 "repeat":(folder("repeat",{"buy":[block("l",[st("a")],repeat=9000)]}),live),
 "foreach":(folder("foreach",{"buy":[block("r",[block("l",[st("a")],repeat={"times":1000},)],during="60s"),]}),live),
 "roles":(folder("roles",{"prep":loop,"buy":loop,"see":loop,"end":loop},{"setup":"prep","teardown":"end"}),live),
 "hops":(folder("hops",{"buy":[block("l",[st("a","hop0")],during="60s")]},{"redirects":{"max":5}}),live),
 "back":(folder("back",{"buy":[block("bg",[st("b")],background={"every":"100ms"}),block("l",[st("a")],during="60s")]}),live),
 "onfail":(folder("onfail",{w:[block("l",[st("a","bad",onFailure=[{"name":"r","type":"retry","retryAfter":0,"retryLimit":900}])],repeat=9)] for w in ("buy","see")}),live),
 "goback":(folder("goback",{"buy":[block("l",[st("b"),st("a","bad",onFailure=[{"name":"g","type":"goto","stepId":"b"}])],during="60s")]}),live),
 # Останавливает maxVisits шага, и команда называет шаг и поле.
 "list":(folder("list",{"buy":ring()}),live),
 "nest":(folder("nest",{"buy":[block("l",ring())]}),live),
 "wide":(folder("wide",{"buy":ring()},{"execution":{"steps":{"buy":{"a":{"maxVisits":150},"b":{"maxVisits":150}}}}}),live),
 "late":(folder("late",{"buy":[block("l",[st("a","bad",onFailure=[{"name":"go","type":"goto","stepId":"b"}]),st("b")],during="60s")]},{"client":{"retry":{"maxAttempts":10,"on":["5xx"]}}}),live),
 "latehang":(folder("latehang",{"buy":[st("a","hang",timeout=90000)],"end":[st("z","z")]},{"teardown":"end"}),live),
 "lateend":(folder("lateend",{"buy":[st("a","hang",timeout=90000)],"end":[st("z","hang",timeout=90000)]},{"teardown":"end"}),live),
 "wrapped":(W+"/late",live),
 # Как в run: после упавшего единственного setup уборки нет.
 "setupfail":(folder("setupfail",{"prep":[st("p","bad")],"buy":[st("a")],"end":[st("z","z")]},{"setup":"prep","teardown":"end"}),live),
 # У списка уборка идёт и после упавшего.
 "setupsfail":(folder("setupsfail",{"prep":[st("p","bad")],"buy":[st("a")],"end":[st("z","z")]},{"setup":["prep"],"teardown":["end"]}),live),
 "usual":(folder("usual",{"buy":[st("a"),st("b")],"see":[block("l",[st("c")],repeat=300)]}),live),
}
for n,(d,c) in cases.items():
    if not only or n in only: go(n,d,*c)
sys.exit(1 if broken else 0)
