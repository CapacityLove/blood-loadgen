<?php
// Сервис SOAP на SoapServer самого PHP; что пришло, лежит в каталоге SEEN.
$path = parse_url($_SERVER["REQUEST_URI"], PHP_URL_PATH);
$raw = file_get_contents("php://input");
$type = $_SERVER["CONTENT_TYPE"] ?? "";
file_put_contents(getenv("SEEN") . "/" . basename($path) . "." . uniqid("", true), json_encode(["type" => $type, "action" => $_SERVER["HTTP_SOAPACTION"] ?? null, "body" => $raw]));
if ($path === "/page") { echo "<html><body>login"; return; }
$got = null;
$server = new SoapServer(null, ["uri" => "urn:rates", "soap_version" => str_starts_with($type, "application/soap+xml") ? SOAP_1_2 : SOAP_1_1]);
class Rates {
    function Session($id) {}
    function GetRate($code) { global $got; $got = $code; if ($code === "none") throw new SoapFault("Client", "user-7 has no rate"); return $code; }
}
$server->setClass("Rates");
ob_start();
$server->handle($raw);
// Fault со статусом 200 бывает у шлюзов.
if ($path === "/quiet") http_response_code(200);
if ($path === "/env") { $text = ob_get_clean(); echo str_replace("SOAP-ENV:", "env:", str_replace("xmlns:SOAP-ENV", "xmlns:env", $text)); return; }
ob_end_flush();
