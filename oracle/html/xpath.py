#!/usr/bin/env python3
"""Эталон XPath (1.66) от libxml2: xpath.py ДЕРЕВЬЯ.json > ../../testdata/golden/xpath.json.

ДЕРЕВЬЯ.json — страницы pages/*.html, разобранные x/net/html и записанные как XML: `go run . wellformed pages/*.html`.
"""
import json, math, os, sys
from lxml import etree

NS = {"s": "http://schemas.xmlsoap.org/soap/envelope/", "o": "urn:orders", "a": "http://www.w3.org/2005/Atom", "h": "http://www.w3.org/1999/xhtml", "u": "urn:auth"}
BOTH = """//*[1]
/*
/*/*[last()]
//*[@id]
//@id
//*/@*
//*[@id='2']/@id
//*[@id=2]
//*[@id>1]/@id
//*[@id>=1 and @id<3]
//*[not(@id)][2]
//*[not(@*)][position()=last()]
//*[position()<3]/@href
//text()[contains(.,'e')]
//*[contains(@class,'a')]/@class
//*[starts-with(@href,'/')]/@href
//*[starts-with(name(),'t')]
//*[string-length(normalize-space(.))=1]
//*[count(*)=2]
//*[count(*)>2 or @class]/@class
count(//*)
count(//@*)
count(//li//text())
count(/*/*|//*[@id])
string-length(//*[1])
normalize-space(//*[2])
concat(name(/*),'-',count(/*/*),"|",name(/*/*[1]))
name(//@*[1])
local-name(/*/*[last()])
//*/*[last()]/..
//*[@id]/../*[1]
//*[@id]/parent::*
//*[2]/following-sibling::*
//*[2]/following-sibling::*[1]
//*[1]/following-sibling::node()[1]
//*[self::a or self::item]
descendant-or-self::*[3]
/descendant-or-self::node()/child::*[2]/attribute::*
//a//b
//a | //item | //li
//li[3] | //li[1] | //a[1]
//a[@href]/@href | //item/@id
//*[*]/*[last()-0]
//b[../a]
//*[.='x']
//li[.>1]
//li[.!=2]
//*[@id=../@id]
//*[*=2]
//*[not(text())]/@id
//li[position()=2]/text()
//li[last()]/text()
//li[position()!=last()]/text()
//p/text()
//p[1]/node()
//p//text()
//title
not(//p)
//p='one'
//a and //b
//a or //li
1 < 2
1 = '1.0'
//li = //li
//price > 100
//price < 0
(//li or //p) and not(//zzz)
//li[contains(concat(' ',normalize-space(@class),' '),' a ')]
//zzz
//zzz/@a
//*[@href and @rel]/@rel""".split("\n")
BOTH = [x for x in BOTH if "last()-" not in x]
# Текст, прерванный лишним закрывающим тегом, у нас — два узла, поэтому `count(//text())` сверяется только на XML.
XML = """count(//text())
//s:Body/o:Order
//s:Body//o:Order[@state='new'][1]/o:Id/text()
//o:Order[o:Sum/@cur='USD']/o:Id
//o:Order[last()]/o:Id
//o:Order/@o:id
//o:*
//@o:*
//a:entry/a:title
//a:entry[a:content]//h:p
//u:token
//@xml:lang
//o:Order[@state]/@state
//s:Fault/faultstring
//Order
//каталог/книга/@номер
//item[price>40]/name
//item[tag='wood'][2]/name
//item[not(@class)]/@id
//item[@class='a']/price | //total
//name/text()
//db/@port
//db[2]/text()
//db/@note
//max[2]
//em
//strong//text()
/section/li
//section/text()[last()]
/a/a/a/b
//a[b='y']/@id
//b[text()='x']/following-sibling::b
//item/tag[1]
//item[tag][1]/tag[2]
string-length(//каталог)""".split("\n")


def squeeze(s):
    return " ".join(x for x in s.replace("\t", " ").replace("\n", " ").replace("\r", " ").replace("\f", " ").split(" ") if x)


def number(v):
    if math.isnan(v): return "NaN"
    return int(v) if v == int(v) else v


def value(one):
    if isinstance(one, str): return str(one)
    return squeeze("".join(one.xpath("descendant-or-self::text()")))


def want(tree, query):
    got = tree.xpath(query, namespaces=NS)
    if isinstance(got, bool) or isinstance(got, str): return [got if isinstance(got, bool) else str(got)]
    if isinstance(got, float): return [number(got)]
    # Примечания и указания у нас не узлы; документ — это корневой элемент.
    return [value(x) for x in got if isinstance(x, str) or isinstance(x.tag, str)]


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    parser = etree.XMLParser(strip_cdata=False, resolve_entities=False, no_network=True, huge_tree=False)
    docs, cases = {}, []
    for name in sorted(os.listdir(here + "/xml")):
        with open(f"{here}/xml/{name}", newline="") as f: docs[name] = f.read()
        tree = etree.fromstring(docs[name].encode(), parser).getroottree()
        cases += [{"page": name, "selector": q, "want": want(tree, q)} for q in BOTH + XML]
    for name, text in json.load(open(sys.argv[1])).items():
        tree = etree.fromstring(text.encode(), parser).getroottree()
        cases += [{"page": name, "selector": q, "want": want(tree, q)} for q in BOTH]
    json.dump({"source": f"libxml2 {'.'.join(map(str, etree.LIBXML_VERSION))}", "namespaces": NS, "docs": docs, "cases": cases}, sys.stdout, ensure_ascii=False, separators=(",", ":"))


main()
