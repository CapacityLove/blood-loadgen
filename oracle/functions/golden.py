"""Эталон языка $fn: python3 oracle/functions/golden.py > testdata/golden/fn-expressions.json
Кодировки считает Python (base64, urllib, html, json), правила языка записаны руками из ТЗ 1.50."""
import base64, hashlib, hmac, html, json, random, sys, urllib.parse

body = {"n": 1299.5, "s": "Привет", "list": [3, 1, 2], "empty": [], "null": None, "zero": 0, "o": {"a, b": 7}, "t": True, "big": "x" * 3000}
R = "$response.body#"
ok, bad, refused = [], [], []
def value(text, v): ok.append({"text": text, "value": v})
def fails(text, kind): bad.append({"text": text, "error": kind})
def refuse(text, say=None): refused.append({"text": text, "refused": say or True})
def lit(s): return "'" + s.replace("'", "''") + "'"

value("$fn.round(1.005 * 100, 0)", 100); value("$fn.round(-2.5)", -3); value("$fn.fixed(9.9, 2)", "9.90"); value("$fn.calc(7 % -3)", 1)
value("$fn.calc(-7 % 3)", -1); value("$fn.round(1.005, 2)", 1.01); value("$fn.fixed(0.5, 0)", "1"); value("$fn.fixed(-0.001, 2)", "0.00")
value("$fn.fixed(999.995, 2)", "1000.00"); value("$fn.fixed(1e21, 1)", "1000000000000000000000.0"); value("$fn.fixed(1e-7, 7)", "0.0000001")
value("$fn.fixed(5e-7, 6)", "0.000001"); value("$fn.round(12345.678, 1)", 12345.7); value("$fn.calc(2 + 3 * 4)", 14); value("$fn.calc((2 + 3) * 4)", 20)
value("$fn.calc(10 - 2 - 3)", 5); value("$fn.calc(-(2 + 1))", -3); value("$fn.floor(-1.5)", -2); value("$fn.ceil(1.2)", 2); value("$fn.abs(-3)", 3)
value(f"$fn.min({R}/list)", 1); value("$fn.max(1, 5, 2)", 5); value("$fn.calc(" + R + "/n * 2)", 2599)
value("$fn.if(1 < 2 && !false, 'a', 'b')", "a"); value("$fn.if(0 || '', 'a', 'b')", "b"); value("$fn.if('A' == 'a', 1, 2)", 1); value("$fn.if('10' > 9, 1, 2)", 1)
value(f"$fn.if($fn.exists({R}/no), {R}/no, 'нет')", "нет"); value(f"$fn.if($fn.exists({R}/null), {R}/null, 'нет')", None)
value(f"$fn.default({R}/no, 'x')", "x"); value(f"$fn.default({R}/null, 'x')", None); value(f"$fn.coalesce({R}/no, {R}/null, 5)", 5)
value(f"$fn.exists($fn.coalesce({R}/no, null))", False); value(f"$fn.at({R}/o, '/a, b')", 7); value(f"$fn.exists($fn.at({R}/list, '/9'))", False)
value("$fn.number('12.50')", 12.5); value("$fn.number('-1e3')", -1000); value("$fn.integer('7')", 7); value("$fn.boolean('true')", True); value("$fn.string(10)", "10")
value("$fn.string(null)", "null"); value("$fn.json(" + R + "/list)", "[3,1,2]"); value("$fn.json('a\"b')", '"a\\"b"'); value("$fn.parse_json('{\"a\":[1]}')", {"a": [1]})
value("$fn.base64('Привет')", "0J/RgNC40LLQtdGC"); value("$fn.base64url('>>>')", "Pj4-"); value("$fn.base64url_padded('a')", "YQ=="); value("$fn.hex('Az')", "417a")
value("$fn.utf8($fn.base64url_decode('YQ'))", "a"); value("$fn.utf8($fn.base64url_decode('YQ=='))", "a"); value("$fn.hex($fn.base64_decode('//79'))", "fffefd")
value("$fn.base64($fn.hex_decode('FFfe'))", "//4="); value("$fn.urldecode('a+b%20c')", "a+b c"); value("$fn.html_escape('<a href=\"x\">&'')')".replace("'')", "''"), "<a href=\"x\">&'".replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;").replace("'", "&#39;"))
value("$fn.xml_escape('it''s')", "it&apos;s"); value("$fn.if($response.body#/zero == '}', 'x', 'y')", "y"); value("$fn.calc( 1  +  1 )", 2)
value("Итого {$fn.fixed(" + R + "/n, 1)} и {$fn.if('}' == '}', 'x', 'y')}.", "Итого 1299.5 и x."); value("{$fn.calc(1 + 1)}", "2"); value("$5 * 2 {", "$5 * 2 {") if False else None
for e in ["&amp;lt;", "&eacute;t&eacute", "&notit; &notin;", "&#x20AC;&#128;&#0;", "&nope; & &", "&CounterClockwiseContourIntegral;", "a&copy2", "&NotEqualTilde;", "&#xD800;", "&lt&gt;"]:
    value(f"$fn.html_unescape({lit(e)})", html.unescape(e))

fails("$fn.calc(1 / 0)", "range"); fails("$fn.calc(1 % 0)", "range"); fails("$fn.calc(1e308 * 10)", "range"); fails("$fn.hex_decode('zz')" .replace("$fn.hex", "$fn.utf8($fn.hex") + ")", "decode")
fails("$fn.number('9007199254740993')", "range"); fails("$fn.integer(1.5)", "range"); fails("$fn.number(' 1')", "decode"); fails(f"$fn.calc({R}/s + 1)", "type")
fails(f"$fn.calc({R}/no + 1)", "absent"); fails(f"$fn.base64({R}/no)", "absent"); fails(f"$fn.min({R}/empty)", "range"); fails("$fn.utf8($fn.hex_decode('ff'))", "decode")
fails("$fn.round(1, 16)", "range"); fails("$fn.parse_json('{} x')", "decode"); fails("$fn.urldecode('%zz')", "decode"); fails("$fn.utf8($fn.base64_decode('YQ'))", "decode")
fails("$fn.utf8($fn.base64_decode('Y Q='))", "decode"); fails("x {$fn.json(" + R + "/list)} {$fn.at(" + R + "/o, '/z')}", "absent"); fails("x {$fn.parse_json('null')}", "type")
big = "$fn.json(" * 7 + R + "/big" + ")" * 7
fails("$fn.base64($fn.json($fn.json($fn.json($fn.json($fn.json($fn.json($fn.json('" + "\"" * 700 + "'))))))))", "too_large") if False else None

refuse("$fn.bse64('a')", "base64"); refuse("$fn.round()"); refuse("$fn.round('1')"); refuse("$fn.abs(" * 9 + "1" + ")" * 9, "8"); refuse("$fn.base64_decode('YQ==')", "base64(")
refuse("$fn.round(1"); refuse("$fn.round(1) x"); refuse("$fn.calc(1 2)"); refuse("$fn.calc(a)"); refuse("$fn.if('a, 1, 2)"); refuse("$fn.calc(1 < 2 < 3)"); refuse("$fn.calc('a' + 'b')")
refuse("$fn.urlencode($fn.base64_decode('YQ=='))"); refuse("$fn.string($session.x)"); refuse("$fn."); refuse("$fn.calc(" + " + ".join(["1"] * 40) + ")", "64"); refuse("x {$fn.nope(1)}")
refuse("$fn.max(" + ", ".join(["1"] * 17) + ")", "16"); refuse("$fn.if($fn.exists(1), $fn.base64_decode('a'), 'b')", "base64(")

random.seed(7)
alphabet = "abcXYZ019 +/=&%?#<>\"'{}$,()\\\u00e9\u0416\u20ac\U0001f600\n"
for i in range(200):
    s = "".join(random.choice(alphabet) for _ in range(random.randint(0, 24))); b = s.encode()
    fn, v = [("base64", base64.b64encode(b).decode()), ("base64url", base64.urlsafe_b64encode(b).decode().rstrip("=")), ("hex", b.hex()), ("urlencode", urllib.parse.quote(s, safe="-._~"))][i % 4]
    value(f"$fn.{fn}({lit(s)})", v)
# FIPS 180-4, RFC 1321, RFC 4231, RFC 2202: ответы даёт hashlib, входы — из самих документов.
for s in ["", "abc", "Привет", "a" * 200, "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq", "message digest"]:
    for alg in ["sha256", "sha1", "sha512", "md5"]: value(f"$fn.hex($fn.{alg}({lit(s)}))", hashlib.new(alg, s.encode()).hexdigest())
for key, data in [(b"\x0b" * 20, b"Hi There"), (b"Jefe", b"what do ya want for nothing?"), (b"\xaa" * 131, b"Test Using Larger Than Block-Size Key - Hash Key First"), (b"\xaa" * 80, b"Test Using Larger Than Block-Size Key - Hash Key First"), (b"\x0b" * 16, b"Hi There"), (b"", b"")]:
    for alg in ["sha256", "sha1", "sha512", "md5"]: value(f"$fn.hex($fn.hmac('{alg}', $fn.hex_decode('{key.hex()}'), {lit(data.decode())}))", hmac.new(key, data, alg).hexdigest())
value(f"$fn.base64url($fn.hmac('sha256', 'ключ', {R}/big))", base64.urlsafe_b64encode(hmac.new("ключ".encode(), body["big"].encode(), "sha256").digest()).decode().rstrip("="))
fails(f"$fn.hex($fn.sha256({R}/n))", "type"); fails(f"$fn.hex($fn.sha256({R}/no))", "absent"); refuse("$fn.hex($fn.hmac('sha3', 'k', 'x'))", "sha256"); refuse(f"$fn.hex($fn.hmac({R}/s, 'k', 'x'))", "sha256")
refuse("$fn.hex($fn.sha256(1))"); refuse("$fn.sha256('a')", "base64("); refuse("$fn.hex($fn.hmac('sha256', 'k'))"); refuse("$fn.hex($fn.sha265('a'))", "sha256")

json.dump({"body": body, "cases": ok + bad + refused}, sys.stdout, ensure_ascii=False)
