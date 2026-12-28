"""Форма и ссылка со страницы (1.67) на живом движке: check.py LOADGEN [случай…].

Эталон тела — Chromium (CHROMIUM=путь): он сам отправляет ту же форму тому же серверу. Без него случай `browser` пропущен."""
import os, re, shutil, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "http"))
from stand import *
import stand

CHROMIUM = os.environ.get("CHROMIUM") or shutil.which("chromium") or shutil.which("google-chrome")
page = {"html": "", "submit": ""}
FORMS = [   # имя, страница, форма, кнопка
    ("вход", '<form id=f method=post action=/send?old=1><input type=hidden name=csrf value="a&amp;b+c/=="><input name=user value=" x "><input type=password name=p value="p w"><button name=go value=1>Go</button></form>', "#f", "[name=go]"),
    ("без кнопки в теле", '<form id=f method=post action=send><input name=a value=1><input type=submit name=s value=S></form>', "#f", ""),
    ("две кнопки", '<form id=f method=post action=/x><input name=a><button name=b value=1>1</button><button name=b value=2 formaction=/send>2</button></form>', "#f", "button[value='2']"),
    ("вложенный fieldset", '<form id=f method=post action=/send><fieldset disabled><legend><input name=l value=1></legend><input name=x value=2><fieldset><input name=y value=3></fieldset></fieldset><fieldset><input name=z value=4><input name=q value=5 disabled></fieldset></form>', "#f", ""),
    ("multiple", '<form id=f method=post action=/send><select name=m multiple><option selected>one two<option value=2 selected>x<option disabled selected>3<option>4</select><select name=e multiple><option>1</select></form>', "#f", ""),
    ("select", '<form id=f method=post action=/send><select name=a><option disabled>0<option>  b   c <option>2</select><select name=b><optgroup disabled><option>1</optgroup><option value="">2</select><select name=c size=3><option>1</select><select name=d><option selected>1<option selected>2</select></form>', "#f", ""),
    ("поле вне формы", '<input name=before value=0 form=f><form id=f method=post action=/send><input name=a value=1><input name=b value=2 form=other></form><textarea name=t form=f>\nline 1\nline 2\r\n</textarea><form id=other></form>', "#f", ""),
    ("base", '<base href="/deep/x/y.html"><form id=f method=post action="../send#frag"><input name=a value=1></form>', "#f", ""),
    ("GET", '<form id=f action="/send?gone=1&a=0"><input name=a value="1 2"><input type=search name=б value="ю*-._~()\'!"><input name=empty></form>', "#f", ""),
    ("multipart", '<form id=f method=POST enctype=multipart/form-data action=/send><input name=\'a"b\' value=1><textarea name=t>x\ny</textarea><input name=ю value=ё><button name=k value=v></button></form>', "#f", "button"),
    ("отметки", '<form id=f method=post action=/send><input type=checkbox name=c checked><input type=checkbox name=c value=2><input type=checkbox name=c value=3 checked><input type=radio name=r value=1 checked><input type=radio name=r value=2 checked><input type=radio name=n value=1></form>', "#f", ""),
    ("пропускаются", '<form id=f method=post action=/send><input type=reset name=r value=1><input type=button name=b value=1><input type=submit name=s value=1><input type=image name=i><button type=button name=t value=1></button><button name=u value=1></button><input value=noname><input name="" value=1><output name=o>1</output><datalist><input name=dl value=1></datalist><input name=last value=1></form>', "#f", ""),
    ("картинка", '<form id=f method=post action=/send><input name=a value=1><input type=image name=i id=im></form>', "#f", "#im"),
    ("без action", '<form id=f method=post><input name=a value=1></form>', "#f", ""),
    ("кнопка меняет вид", '<form id=f action=/send><input name=a value=1><button name=b formmethod=post formenctype=multipart/form-data value=2></button></form>', "#f", "[name=b]"),
    ("виды полей", '<form id=f method=post action=/send><input type=email name=e value=" a@b.c "><input type=range name=r><input type=color name=c><input type=unknown name=u value="1&#10;2"><input type=hidden name=h value="1&#10;2"><input type=hidden name=_charset_></form>', "#f", ""),
    ("разметка с ошибками", '<table><form id=f method=post action=/send><tr><td><input name=a value=1></td></tr></form><tr><td><input name=b value=2></table><p><input name=c value=3>', "#f", ""),
    ("вложенная форма", '<form id=f method=post action=/send><input name=a value=1><form id=g action=/no><input name=b value=2></form><input name=c value=3></form><input name=d value=4>', "#f", ""),
]

@route("/shop/page")
async def shown(req, rep):
    if req.method == "GET": await rep.send(200, [("content-type", "text/html; charset=utf-8")], page["html"].encode())
    else: await rep.send()

def wire(r):
    """Запрос без случайной границы частей."""
    kind, body = r.h("content-type") or "", r.body
    if m := re.search("boundary=(.+)", kind): kind, body = kind.replace(m[1], "B"), body.replace(m[1].encode(), b"B")
    return r.method, r.target, kind, body

@check
def browser():
    if not CHROMIUM: return print("пропущен: нет Chromium")
    wrong = []
    for name, html, form, button in FORMS:
        press = f"document.querySelector({json.dumps('#f ' + button)})" if button else "null"
        want = drive(html + f"<script>onload=()=>{{const f=document.querySelector('{form}');f.noValidate=true;const b={press};b?b.click():f.submit()}}</script>")
        page["html"] = html
        path = urllib.parse.urlsplit(want[1]).path
        pick = {"selector": form, **({"submit": button} if button else {})}
        for way in ("шаг", "текст"):
            s = run(posting(pick, want[0], path, whole=way == "шаг"), threads=1)
            got = [wire(r) for r in reqs if not first(r)]
            if got != [want]: wrong.append(f"{name}, {way}: {got[:1]} {faults(s)}, а Chromium {want}")
    if wrong: raise AssertionError("\n".join(wrong))

def first(r): return r.method == "GET" and r.target == "/shop/page"

def drive(html):
    page["html"] = html; reqs.clear()
    with tempfile.TemporaryDirectory(dir=tmp) as home:
        p = subprocess.Popen([CHROMIUM, "--headless=new", "--no-sandbox", "--disable-gpu", "--no-first-run", f"--user-data-dir={home}", "--remote-debugging-port=0", HTTP + "/shop/page"], stdout=-3, stderr=-3, start_new_session=True)
        try:
            end = time.time() + 60
            while time.time() < end:
                if found := [r for r in reqs if not first(r) and r.path != "/favicon.ico"]: return wire(found[0])
                time.sleep(.05)
            raise AssertionError(f"Chromium не отправил форму: {[r.target for r in reqs]}")
        finally:
            os.killpg(p.pid, 9); p.wait(); time.sleep(.2)

def posting(pick, method, path, whole=True, rate=1, dur=1, outputs=None, second=None, **form):
    out = {"f": {"context": "$response.body", "type": "form", "part": "whole", **pick}} if whole else {"f": "$response.body"}
    a = step("a", "page", outputs={**out, **(outputs or {})})
    b = step("b", "send", http={"form": {"from": "$steps.a.outputs.f", **pick, **form}}, **(second or {}))
    return plan([flow([a, b], [ph(dur=dur, rate=rate)])], ops=[op("page", path="/shop/page"), op("send", path=path, method=method)])

live = set()
@route("/shop/login")
async def login(req, rep):
    if req.method == "GET":
        t = f"t&\"{len(live)}/{os.urandom(6).hex()}"; live.add(t)
        esc = t.replace("&", "&amp;").replace('"', "&quot;")
        return await rep.send(200, [("content-type", "text/html")], f'<form id=login method=post><input type=hidden name=csrf value="{esc}"><input name=user><input name=drop value=1></form>'.encode())
    got = urllib.parse.parse_qs(req.body.decode(), True)
    ok = got.get("csrf", [""])[0] in live and got.get("user") == ["ю 1"] and got.get("new") == ["2", "3"] and "drop" not in got
    if ok: live.discard(got["csrf"][0])
    await rep.send(200 if ok else 403)

@check
@threads
def csrf(n):
    """1 000 входов: у каждой страницы свой одноразовый признак; поля заменяются, убираются и добавляются."""
    live.clear()
    p = posting({"selector": "#login"}, "POST", "/shop/login", rate=250, dur=4, user="", fields={"user": "ю 1", "drop": None, "new": ["2", "3"]})
    p["operations"][0]["path"] = "/shop/login"; p["workflows"][0]["program"]["steps"][1]["http"]["form"].pop("user")
    s = run(p, threads=n)
    same("входы", (s["requests"], s["failed_rate"], len(live)), (2000, 0, 0))

@check
def refusals():
    """Чужой адрес, другой путь, другой метод, нет формы, `text/plain`: запрос не уходит, и причина названа."""
    def code(html, method="POST", path="/send", pick={"selector": "#f"}):
        page["html"] = html; s = run(posting(pick, method, path)); extra = [r.target for r in reqs if not first(r)]
        row = [t for f in s["failures"] if f["operation"] == "send" for t in f["transport"]]
        return [t["code"] for t in row], extra, json.dumps(row, ensure_ascii=False)
    for html, want, words in (
        ('<form id=f method=post action="https://evil.example/">', "address_not_allowed", ["evil.example"]),
        ('<form id=f method=post action="/other">', "address_not_allowed", ["/other", "/send"]),
        ('<form id=f action="/send">', "address_not_allowed", ["GET", "POST"]),
        ('<form id=f method=post action="javascript:x()">', "url_invalid", []),
        ('<form id=g name=n action="/a?secret=1"><input type=hidden name=h value=CANARY-7f3a91></form>', "form_not_found", ["#f", "form#g[name=n] action=/a"]),
        ('<form id=f method=post enctype=text/plain action=/send>', "form_rejected", ["text/plain"]),
        ('<form id=f method=dialog>', "form_rejected", ["dialog"])):
        codes, extra, text = code(html)
        same(html, (codes, extra), ([want], []))
        for w in words:
            if w not in text: raise AssertionError(f"{html}: в {text} нет {w}")
        if "CANARY" in text or "secret=1" in text: raise AssertionError(text)

@check
def parts():
    """Поля, адрес, метод и вид формы — отдельные выходы шага."""
    page["html"] = '<form id=f method=post action=/send?x=1 enctype=multipart/form-data><input name=a value=1><input name=b value=2><input name=b value=3>'
    one = lambda part: {"context": "$response.body", "type": "form", "selector": "#f", "part": part}
    a = step("a", "page", outputs={k: one(k) for k in ("fields", "action", "method", "enctype")})
    b = step("b", "ok", parameters=q(a="$steps.a.outputs.fields#/a", b="$steps.a.outputs.fields#/b/1", action="$steps.a.outputs.action", method="$steps.a.outputs.method", enctype="$steps.a.outputs.enctype"))
    run(plan([flow([a, b], [ph(rate=1)])], ops=[op("page", path="/shop/page"), op()]))
    same("выходы", reqs[-1].q, {"a": "1", "b": "3", "action": HTTP + "/send?x=1", "method": "POST", "enctype": "multipart/form-data"})
    page["html"] = "<p>"; s = run(plan([flow([a, b], [ph(rate=1)])], ops=[op("page", path="/shop/page"), op()]))
    same("нет формы", (len(reqs), s["workflows"][0]["failed_at"]), (1, [{"step": "a", "count": 1}]))

@check
@threads
def follow_link(n):
    """Случайный товар из списка: путь подходит под шаблон, запросы собраны под одной операцией."""
    page["html"] = '<base href="/p/"><a href=/about>?</a>' + "".join(f'<a class=product href="{i}?q=a&amp;b#x">{i}</a>' for i in range(20))
    def go(selector="a.product", match="random", rate=200, whole=True):
        out = {"f": {"context": "$response.body", "type": "links", "selector": selector}} if whole else {"f": "$response.body"}
        a, b = step("a", "page", outputs=out), step("b", "product", http={"follow": {"from": "$steps.a.outputs.f", "selector": selector, "match": match}})
        s = run(plan([flow([a, b], [ph(rate=rate)])], ops=[op("page", path="/shop/page"), op("product", path="/p/{id}")]), threads=n)
        return s, [r.target for r in reqs if r.path != "/shop/page"]
    for whole in (True, False):
        s, got = go(whole=whole)
        same("запросы", (s["requests"], s["failed_rate"], len(got), len(set(got))), (400, 0, 200, 20))
        same("адрес", sorted(set(got))[:2], ["/p/0?q=a&b", "/p/10?q=a&b"])
    same("последний", go(match="last", rate=1)[1], ["/p/19?q=a&b"])
    for selector, code in (("a.none", "link_not_found"), ("a:not(.product)", "address_not_allowed")):
        s, got = go(selector, "first", 1); same(selector, (faults(s), got), ({(code, "send"): 1}, []))

if __name__ == "__main__": main(sys.argv[2:])
