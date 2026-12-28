"""Приёмка 7.15: папка LOAD/ → движок → moto (настоящие очереди, S3 и проверка подписи) и заглушка с отказами. folder.py LOADGEN"""
import atexit, base64, json, os, subprocess, sys, tempfile, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__)); sys.path[:0] = [here, os.path.dirname(here)]
from loadfolder import check, done, folder, run, same, step
from stub import *
import boto3, botocore.config
work = tempfile.mkdtemp(); cert = certificate(work); SECRETS = {"AWS_ID": ID, "AWS_KEY": KEY}; TRUST = ["--ca-cert", cert[0]]
def auth(service, **x): return {"type": "aws-sigv4", "service": service, "region": "eu-west-1", "accessKeyId": {"secret": "AWS_ID"}, "secretAccessKey": {"secret": "AWS_KEY"}, **x}
def cloud(id, service, block, **x): return {"stepId": id, "x-capacitylab-load": {**({"auth": auth(service)} if service else {}), **block}, **x}
def make(steps, workflows=None, inputs={"id": {"kind": "uuid"}}, **x): return folder(steps, inputs=inputs, block={"secrets": list(SECRETS), **x.pop("block", {})}, secrets=SECRETS, workflows=workflows, **x)
def why(s, operation): return next((f["reasons"] for f in s.get("failures", []) if f["operation"] == operation), {})
def hidden(what, *texts): same(f"{what}: ключа нет ни в сводке, ни в выводе", [w for w in (KEY, ID) if any(w in t for t in texts)], [])
import socket
with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
env = {**os.environ, "MOTO_LAMBDA_STUB_ECR": "false"}
moto = subprocess.Popen(["moto_server", "-H", "127.0.0.1", "-p", str(port), "-s", "-c", cert[0], "-k", cert[1]], env=env, stdout=subprocess.DEVNULL, stderr=open(work + "/moto.log", "w")); atexit.register(moto.kill)
MOTO = f"https://127.0.0.1:{port}"
def client(name): return boto3.client(name, endpoint_url=MOTO, region_name="eu-west-1", aws_access_key_id=ID, aws_secret_access_key=KEY, verify=cert[0], config=botocore.config.Config(s3={"addressing_style": "path"}))
for _ in range(60):
    try: client("sqs").list_queues(); break
    except Exception: time.sleep(0.5)
sqs, sns, kinesis, events, s3 = (client(n) for n in ("sqs", "sns", "kinesis", "events", "s3"))
def drain(url):
    out = []
    while got := sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, AttributeNames=["All"], MessageAttributeNames=["All"]).get("Messages"):
        out += got
        for m in got: sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
    return out
for threads in () if "check" in sys.argv else (1, 4):
    tag = f"t{threads}"
    plain = sqs.create_queue(QueueName=f"plain-{tag}")["QueueUrl"]; fifo = sqs.create_queue(QueueName=f"q-{tag}.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
    topic = sns.create_topic(Name=f"top-{tag}")["TopicArn"]; heard = sqs.create_queue(QueueName=f"heard-{tag}")["QueueUrl"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=sqs.get_queue_attributes(QueueUrl=heard, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"])
    kinesis.create_stream(StreamName=f"st-{tag}", ShardCount=2); s3.create_bucket(Bucket=f"b-{tag}", CreateBucketConfiguration={"LocationConstraint": "eu-west-1"})
    key = "load/{$inputs.id}/a b+я"; bucket = {"bucket": f"b-{tag}"}
    steps = [cloud("plain", "sqs", {"aws": {"sqs": {"queue": plain, "messages": [{"body": {"id": "$inputs.id", "note": "it's \"{$inputs.id}\"", "n": [1, None]}, "attributes": {"kind": "x-{$inputs.id}"}}, {"body": "text {$inputs.id}"}]}}}),
        cloud("fifo", "sqs", {"aws": {"sqs": {"queue": fifo, "messages": [{"body": "same", "groupId": "a"}, {"body": "same", "groupId": "a"}]}}}),
        cloud("each", "sqs", {"foreach": {"in": "$fn.parse_json('[1,2,3,4,5,6]')", "max": 6, "concurrency": 6}, "aws": {"sqs": {"queue": fifo, "messages": [{"body": "same", "groupId": "a"}]}}}),
        cloud("topic", "sns", {"aws": {"sns": {"topic": topic, "messages": [{"body": {"id": "$inputs.id"}, "subject": "s"}]}}}),
        cloud("stream", "kinesis", {"aws": {"kinesis": {"stream": f"st-{tag}", "records": [{"data": {"id": "$inputs.id"}, "partitionKey": "$inputs.id"}, {"data": "я", "partitionKey": "b"}]}}}),
        cloud("bus", "events", {"aws": {"eventbridge": {"events": [{"source": "load", "detailType": "made", "detail": {"id": "$inputs.id"}}]}}}),
        cloud("put", "s3", {"s3": {**bucket, "put": {"key": key, "bytes": "3MiB"}}}), cloud("file", "s3", {"s3": {**bucket, "put": {"key": "f/{$inputs.id}", "file": "pic", "contentType": "image/png"}}}),
        cloud("part", "s3", {"s3": {**bucket, "get": {"key": key, "range": "0-9"}}}), cloud("copy", "s3", {"s3": {**bucket, "copy": {"key": "copy/{$inputs.id}", "from": f"b-{tag}/" + key}}}),
        cloud("list", "s3", {"s3": {**bucket, "list": {"prefix": "copy/", "maxKeys": 5}}}), cloud("gone", "s3", {"s3": {**bucket, "delete": {"key": "f/{$inputs.id}"}}})]
    png = b"\x89PNG" + bytes(range(256))
    s, out = run(make(steps, data={"pic": {"path": "data/p.png", "contentType": "image/png"}}, files={"data/p.png": png}), MOTO, threads, "--iterations", "4", *TRUST, env=SECRETS)
    same(f"{threads}: moto: провалов нет", (s["requests"], s["failed_rate"], s.get("failures", [])), (4 * (len(steps) + 5), 0, []))
    if s["requests"] != 4 * (len(steps) + 5): print(json.dumps({k: s.get(k) for k in ("workflows", "expression_failures", "generator_errors")})[:2500], out[-900:]); done()
    got = drain(plain); bodies = [m["Body"] for m in got]; own = [json.loads(b) for b in bodies if b.startswith("{")]
    same(f"{threads}: SQS: тело с кавычками цело", (len(got), len({o["id"] for o in own}), all(o["note"] == f'it\'s "{o["id"]}"' and o["n"] == [1, None] for o in own), sorted(b[5:] for b in bodies if b.startswith("text ")) == sorted(o["id"] for o in own)), (8, 4, True, True))
    same(f"{threads}: SQS: атрибут", {m["MessageAttributes"]["kind"]["StringValue"] for m in got if m.get("MessageAttributes")}, {"x-" + o["id"] for o in own})
    same(f"{threads}: FIFO: одинаковые сообщения не съедены, и проходы foreach разом тоже", len(drain(fifo)), 8 + 4 * 6)
    same(f"{threads}: SNS дошёл до подписчика", {json.loads(json.loads(m["Body"])["Message"])["id"] for m in drain(heard)}, {o["id"] for o in own})
    records = [r["Data"] for sh in kinesis.list_shards(StreamName=f"st-{tag}")["Shards"] for r in kinesis.get_records(ShardIterator=kinesis.get_shard_iterator(StreamName=f"st-{tag}", ShardId=sh["ShardId"], ShardIteratorType="TRIM_HORIZON")["ShardIterator"])["Records"]]
    same(f"{threads}: Kinesis", (len(records), records.count("я".encode()), {json.loads(r)["id"] for r in records if r.startswith(b"{")}), (8, 4, {o["id"] for o in own}))
    objects = s3.list_objects_v2(Bucket=f"b-{tag}")["Contents"]
    same(f"{threads}: S3: ключи и размеры", sorted((o["Key"], o["Size"]) for o in objects), sorted((k.format(o["id"]), 3 << 20) for o in own for k in ("load/{}/a b+я", "copy/{}")))
    hidden(f"{threads}: moto", json.dumps(s), out)
    stub = Stub(cert); flows, want = [], {}
    batch = lambda n: [{"data": f"r{i}", "partitionKey": "k"} for i in range(n)]
    for id, one, reason in (("ok", cloud("ok", "lambda", {"aws": {"lambda": {"function": "arn:aws:lambda:eu-west-1:1:function:f", "event": {"id": "$inputs.id"}}}}), ""), ("threw", cloud("threw", "lambda", {"aws": {"lambda": {"function": "broken"}}}), "function_error"),
        ("ten", cloud("ten", "kinesis", {"aws": {"kinesis": {"stream": "s", "records": batch(10)}}}), "partial_failure:3"), ("nine", cloud("nine", "kinesis", {"aws": {"kinesis": {"stream": "s", "records": batch(9)}}}), ""),
        ("sns", cloud("sns", "sns", {"aws": {"sns": {"topic": "t", "messages": [{"body": "x"}]}}}), "partial_failure:1"), ("bus", cloud("bus", "events", {"aws": {"eventbridge": {"events": [{"source": "a", "detailType": "b", "detail": {}}] * 2}}}), "partial_failure:2"),
        ("sqs", cloud("sqs", "sqs", {"aws": {"sqs": {"queue": "q", "messages": [{"body": "x"}]}}}), "partial_failure:1"), ("copy", cloud("copy", "s3", {"s3": {"copy": {"key": "a", "from": "b/c"}}}), "s3_error:InternalError"),
        ("pub", cloud("pub", "", {"pubsub": {"publish": {"topic": "projects/p/topics/t", "messages": [{"data": {"id": 1}, "attributes": {"a": "b"}}]}}}), "")):
        flows.append({"workflowId": id, "steps": [one], **({"inputs": {"type": "object", "properties": {"id": {"type": "string"}}}} if id == "ok" else {})}); want[id] = reason
    d = folder([], block={"secrets": list(SECRETS), "inputs": {"ok": {"id": {"kind": "uuid"}}}}, secrets=SECRETS, workflows=flows)
    s, out = run(d, stub.url, threads, "--iterations", str(2 * len(flows)), *TRUST, env=SECRETS)
    n = {o["operation"]: o["requests"] for o in s["operations"]}
    same(f"{threads}: отказы при 200", {id: why(s, id) for id in want}, {id: {r: n[id]} if r else {} for id, r in want.items()})
    same(f"{threads}: подпись сошлась с botocore", stub.wrong, []); same(f"{threads}: слов сервиса в отчёте нет", "user 7" in json.dumps(s) + out, False)
    same(f"{threads}: про Lambda сказано", "past the API gateway" in out, True); hidden(f"{threads}: заглушка", json.dumps(s), out)
    stub = Stub(cert); big = 100 << 20
    out_file = tempfile.mkdtemp() + "/peak"
    peaks = {}
    for size in ("1KiB", "100MiB"):
        d = make([cloud("big", "s3", {"s3": {"put": {"key": "k/{$inputs.id}", "bytes": size}}}, timeout=120000, outputs={"tag": "$response.header.etag"})], block={"model": {"kind": "closed", "users": 20, "maxRate": 100, "think": "0ms-0ms"}})
        import threading as th; live, peak = [True], [0]
        def watch():
            while live[0]:
                for pid in subprocess.run(["pgrep", "-f", "^" + os.path.abspath(sys.argv[1]) + " run"], capture_output=True, text=True).stdout.split():
                    try: peak[0] = max(peak[0], int(next(l for l in open(f"/proc/{pid}/status") if l.startswith("VmRSS")).split()[1]) // 1024)
                    except (OSError, StopIteration): pass
                time.sleep(0.05)
        w = th.Thread(target=watch, daemon=True); w.start(); stub.seen.clear(); stub.most = 0
        s, out = run(d, stub.url, threads, "--iterations", "20", *TRUST, env=SECRETS); live[0] = False; w.join(); peaks[size] = peak[0]
        if s["failed_rate"]: print(json.dumps(s.get("failures"))[:600])
    puts = [x for x in stub.seen if x[1] == "PUT"]
    same(f"{threads}: 20 объектов по 100 МиБ, одновременно {stub.most}", (len(puts), {x[4][0] for x in puts}, len({x[4][1] for x in puts}), s["failed_rate"], stub.wrong, stub.most >= 15), (20, {big}, 1, 0, [], True))
    print(f"        RSS: {peaks} МиБ"); same(f"{threads}: RSS вырос меньше чем на 100 МиБ", 0 < peaks["1KiB"] and peaks["100MiB"] - peaks["1KiB"] < 100, True)
code, text = check(make([cloud("a", "s3", {"s3": {"delete": {"key": "k"}}})])); print(text if "load-testing policy" not in text else "", end=""); same("check: политика провайдера один раз", (code, text.count("load-testing policy")), (0, 1))
code, text = check(make([cloud("a", "sqs", {"s3": {"delete": {"key": "k"}}})])); same("check: подпись чужого сервиса", (code != 0, "service: s3" in text), (True, True))
done()
