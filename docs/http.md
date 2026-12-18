<h1 align = 'center'>
  Asyncio HTTP
</h1>

<p align = 'center'>
  An HTTP/1.1 and HTTP/2 client and server with WebSocket , written in pure PHP on top of the Asyncio sockets
</p>

* * *

## 🧩 Overview

| Piece | Purpose |
|------------|------------|
| `Http\Client` | Requests over HTTP/1.1 and HTTP/2 with pooling , redirects , cookies , authentication , retries and proxies |
| `Http\Server` | Serves HTTP/1.1 and HTTP/2 on TCP , TLS and unix sockets with limits and a graceful close |
| `Http\Router` , `Http\Middleware` , `Http\StaticFiles` | Routing , groups , middleware and files |
| `Http\WebSocket` | RFC 6455 for the client and for the server |
| `Http\Request` , `Response` , `Headers` , `Body` , `Uri` , `Cookie` , `CookieJar` , `Multipart` , `Upload` , `Auth` | The messages |
| `Http\Hpack` , `Http\Http2` , `Http\Http1` | The protocols themselves |

There is no cURL and no `ext-http` behind this , the parsers , HPACK with Huffman coding , the HTTP/2 framing and flow control are part of the library

* * *

## 📤 Client

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Http\Client;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Http\get;

async(function() : void {
    echo get('https://example.org/')->read() , PHP_EOL;

    $client = new Client(base : 'https://api.example.org',timeout : 15,headers : ['accept'=>'application/json'],retries : 2);
    $user = $client->get('/users/7',query : ['fields'=>'name,email'])->throw()->decode();
    $created = $client->post('/users',json : ['name'=>'Tak']);
    echo $created->getStatus() , ' ' , $created->getHeader('location') , PHP_EOL;
    $client->post('/login',form : ['user'=>'tak','password'=>'secret']);
    $client->post('/avatars',multipart : ['title'=>'me','file'=>\Tak\Asyncio\Http\Upload::from('/tmp/me.png')]);
    $client->download('/reports/big.csv','/tmp/big.csv');
    $client->close();
});

Loop::run();
```

### Requests

`request($method,$uri,...)` and the shortcuts `get()` , `head()` , `post()` , `put()` , `patch()` , `delete()` and `options()` take these named options

| Option | Meaning |
|------------|------------|
| `headers` | Headers of this request |
| `query` | An array merged into the query string |
| `body` | A string , an array ( sent as JSON ) , a resource , an iterable , a generator , a closure or a `Body` , streamed without buffering |
| `json` | A value sent as JSON |
| `form` | An array sent as `application/x-www-form-urlencoded` |
| `multipart` | An array or a `Multipart` , files are `Upload` objects and are streamed from disk |
| `timeout` | The deadline of the whole exchange until the headers of the response arrived |
| `redirects` | How many redirects to follow , `0` returns the redirect itself |
| `auth` | An `Auth` for this request , `false` turns the client's one off |
| `retries` | Overrides the client's retries |
| `progress` | A closure called with `upload` or `download` , the bytes so far and the total when it is known |
| `cancellation` | A `Cancellation` that aborts the request and the reading of its body |
| `attributes` | Free values kept on the `Request` for interceptors |

### Responses

- `getStatus()` , `getReason()` , `getVersion()` ( `1.1` or `2` ) , `getHeaders()` , `getHeader($name)` , `getContentType()` , `getCookies()` , `getTrailers()`
- `read($limit)` buffers the body and returns it , `decode()` parses JSON , `getBody()` streams it : `foreach($response->getBody() as $chunk)` , `read()` , `save($path)` , `flow()`
- `isOk()` , `isRedirect()` , `throw()` throws an `HttpError` for a status of 400 and above
- `getRequest()` is the request that was answered , `getPrevious()` the redirect before it
- Compressed bodies ( `gzip` , `deflate` ) are decoded while streaming unless `decompress : false`

### The client

| Option | Default | Meaning |
|------------|------------|------------|
| `base` | none | A URI that relative URIs are resolved against |
| `headers` | none | Headers of every request |
| `timeout` , `connectTimeout` , `readTimeout` , `idleTimeout` | `30` , `10` , `60` , `60` | Seconds until the response headers , for connecting , between two chunks of a body and for an idle connection |
| `redirects` | `10` | Redirects to follow , `303` and friends change the method like a browser , credentials are not sent to another origin |
| `cookies` | `true` | A `CookieJar` , `true` for a new one or `false` |
| `auth` | none | `Auth::basic()` , `Auth::bearer()` , `Auth::digest()` or `Auth::custom()` |
| `proxy` | none | Anything the `Socket\Connector` accepts , SOCKS and HTTP proxies and chains |
| `tls` | verify with the system store | A `TlsContext` |
| `http2` | `true` | `true` negotiates with ALPN over TLS , `false` forces HTTP/1.1 , `'prior'` speaks HTTP/2 over cleartext with prior knowledge |
| `maxConnections` , `maxTotal` | `8` , `256` | Connections per origin and in total , more requests wait in line |
| `maxStreams` | `100` | Concurrent streams on one HTTP/2 connection |
| `retries` , `retryDelay` | `0` , `0.2` | Retries of idempotent requests with a replayable body after connection errors and `429` , `502` , `503` , `504` , with backoff and `Retry-After` |
| `limiter` | none | A `Sync\RateLimiter` every request passes |
| `decompress` | `true` | Ask for and decode `gzip` and `deflate` |
| `maxHeaderSize` | `65536` | The largest response head |
| `window` | 1 MB | The HTTP/2 receive window of a stream |
| `connector` , `resolver` | shared | Replace the connector or the resolver |
| `userAgent` | `Asyncio` | The `User-Agent` header |

```php
use Tak\Asyncio\Http\Auth;

use Tak\Asyncio\Http\Request;

use Tak\Asyncio\Http\Response;

$client = new Client(auth : Auth::bearer(fn() : string => currentToken()));

$client->intercept(function(Request $request,callable $next) : Response {
    $request->setHeader('x-request-id',bin2hex(random_bytes(8)));
    return $next($request);
});

$client->on('response',function(Request $request,Response $response) : void {
    error_log($request->getMethod().' '.$request->getUri().' '.$response->getStatus());
});

$responses = $client->batch(['/a','/b',new Request('POST','/c',body : 'x')],concurrency : 10);
```

- `intercept()` wraps every request , `on()` listens to `request` , `response` , `error` , `redirect` and `retry`
- `batch($requests,$concurrency)` runs many requests and returns responses or the errors , with the keys kept , every body is buffered
- `getStats()` counts requests , connections , reuse , retries and streams
- `close()` closes every connection , a client that is dropped closes them too

* * *

## 📥 Server

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Http\Router;

use Tak\Asyncio\Http\Request;

use Tak\Asyncio\Http\Response;

use Tak\Asyncio\Http\Middleware;

use Tak\Asyncio\Http\Server;

use Tak\Asyncio\Socket\TlsContext;

$router = new Router;

$router->use(Middleware::compress(),Middleware::cors());

$router->get('/',fn() : string => 'hello');

$router->get('/users/{id:\d+}',fn(Request $request) : array => ['id'=>intval($request->getParam('id'))]);

$router->post('/upload',function(Request $request) : Response {
    foreach($request->files() as $file){
        $file->moveTo('/var/uploads/'.$file->getSafeName());
    }
    return Response::empty(201);
});

$router->group('/admin',function(Router $admin) : void {
    $admin->get('/stats',fn() : array => ['ok'=>true]);
},Middleware::basicAuth(['admin'=>'secret']));

$router->files('/assets','/var/www/assets',maxAge : 3600);

$server = new Server($router,maxConnections : 10000,requestTimeout : 30);

$server->listen('0.0.0.0',8080);

$server->listen('0.0.0.0',8443,new TlsContext(certificateFile : 'cert.pem',privateKeyFile : 'key.pem'));

Loop::onSignal(SIGTERM,fn() : null => $server->close(grace : 10));

Loop::run();
```

- A handler receives the `Request` and returns a `Response` , a string ( HTML ) , an array or object ( JSON ) , `null` ( 204 ) or a `Body`
- `Response::text()` , `html()` , `json()` , `redirect()` , `empty()` , `stream()` and `file()` build responses , `stream()` takes a generator and is sent while it yields
- The request body is streamed : `$request->getBody()` , or `text()` , `json()` , `form()` , `files()` and `input()` which buffer up to `maxBodySize`
- `getParam()` reads route parameters , `getQuery()` the query , `getCookie()` cookies , `getClient()` the peer address , `getCancellation()` is cancelled when the client goes away
- An exception becomes a `500` , an `HttpError` its own status , `exposeErrors : true` puts the message in the body
- HTTP/2 is negotiated with ALPN on TLS listeners and accepted with prior knowledge on cleartext ones , `http2 : false` turns it off

| Option | Default | Meaning |
|------------|------------|------------|
| `middleware` | none | Middleware around every request |
| `headerTimeout` | `10` | Seconds a client may take to send its request head |
| `idleTimeout` | `60` | Seconds a keep-alive connection may stay silent |
| `requestTimeout` | `0` | Seconds a handler may run , then the request is cancelled and answered with `503` |
| `writeTimeout` | `60` | Seconds a write may stall on a slow reader |
| `maxHeaderSize` | `16384` | The largest request head , `431` beyond it |
| `maxBodySize` | 16 MB | The largest buffered request body , `413` beyond it |
| `maxConnections` | `0` | Connections served at once , `0` is unlimited |
| `maxRequests` | `0` | Requests handled at once , more are answered with `503` and `Retry-After` |
| `maxRequestsPerConnection` | `0` | Requests on one connection before it is closed |
| `maxStreams` | `100` | Concurrent HTTP/2 streams of one connection |
| `log` | none | A closure that receives one entry per request , `Server::format($entry)` makes a line of it |
| `name` | `Asyncio` | The `Server` header , `null` sends none |

`on()` listens to `request` , `response` , `error` , `connect` and `disconnect`. `close($grace)` stops accepting , sends `GOAWAY` on HTTP/2 , lets running requests finish for `$grace` seconds and then cancels them

An HTTP/1.1 connection that is closed after an answer , an error like `400` or `413` or `connection: close` , lingers for up to 2 seconds : the server stops writing and keeps taking what the client still sends , so the client can read the answer even when it was in the middle of its upload. A WebSocket that is closed for a protocol error does the same after its close frame

### Routing and middleware

- Patterns : `/users/{id}` , `/users/{id:\d+}` with a regular expression , `/files/{path*}` for the rest of the path
- `get()` , `post()` , `put()` , `patch()` , `delete()` , `head()` , `options()` , `any()` , `add($methods,...)` , `fallback()` , `group($prefix,$define,...$middleware)`
- A path that exists with another method answers `405` with `Allow` , `OPTIONS` and `HEAD` are answered automatically
- A middleware is `function(Request $request,callable $next) : mixed` , it can answer by itself or change what `$next($request)` returned

| Middleware | Purpose |
|------------|------------|
| `Middleware::cors()` | CORS headers and preflight requests |
| `Middleware::compress()` | `gzip` and `deflate` for the listed content types , streamed |
| `Middleware::basicAuth()` , `bearerAuth()` | Authentication , the user is in `$request->getAttribute('user')` |
| `Middleware::rateLimit($rate,$burst,$key)` | A token bucket per client address or per key , `429` with `Retry-After` , at most `maxKeys` buckets |
| `Middleware::timeout($seconds,$status)` | A deadline for one route |
| `Middleware::bodyLimit($bytes)` | A smaller body limit for one route |
| `Middleware::conditional()` | `ETag` and `304` |
| `Middleware::headers()` , `secure()` | Fixed headers and the usual security headers |

`StaticFiles` serves a directory with content types , `ETag` , `Last-Modified` , ranges and `HEAD` , refuses to leave the directory and hides dot files unless told otherwise

* * *

## 🔄 WebSocket

```php
use Tak\Asyncio\Http\WebSocket;

$router->websocket('/chat',function(WebSocket $socket,Request $request) : void {
    foreach($socket as $message){
        $socket->send('echo '.$message,$socket->isBinary());
    }
},protocols : ['chat.v1'],origins : ['https://app.example.org'],maxMessageSize : 1 << 20);

$socket = $client->websocket('wss://example.org/chat',protocols : ['chat.v1']);

$socket->send('hello');

echo $socket->receive(timeout : 5) , PHP_EOL;

$socket->sendJson(['type'=>'bye']);

$socket->close(1000,'done');
```

- Text and binary messages , fragmentation in both directions , ping and pong , close codes and reasons , masking , UTF-8 validation and a size limit per message
- `receive()` returns `null` when the peer closed , `getCloseCode()` and `getCloseReason()` say why
- `ping()` returns the round trip time , it needs another task that is reading from the socket at that moment

`Http\WebSocket` is the only WebSocket class of the library , the older `Socket\WebSocket` is merged into it

```php
use Tak\Asyncio\Http\WebSocket;

use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\StreamSocket;

$socket = WebSocket::connect('wss://example.org/stream',protocols : ['binary'],headers : ['origin'=>'https://example.org']);

$socket->write($bytes);

$chunk = $socket->read(4096,timeout : 5);

Server::listen('0.0.0.0',9000)->serve(function(StreamSocket $client) : void {
    $socket = WebSocket::accept($client,protocols : ['binary'],headers : ['x-served-by'=>'asyncio']);
    while(is_string($chunk = $socket->read())){
        $socket->write($chunk);
    }
});
```

- `WebSocket::connect()` is the short form of `$client->websocket()` , it uses the default client unless `client :` is given
- `WebSocket::accept()` does the server handshake on a plain socket or `Connection` without the HTTP server , a refused handshake is answered with its status and thrown as `HttpError`
- `read()` and `write()` use the socket like a stream : `write()` sends one binary message and returns its length , `read()` hands out the received messages piece by piece , up to `$length` bytes at a time , both return `false` when the socket is closed
- Methods that the WebSocket does not have , like `getPeerName()` , go to the underlying `StreamSocket`
- The client upgrades over HTTP/1.1 , also through proxies and TLS

* * *

## 🚦 HTTP/1.1 and HTTP/2

| | HTTP/1.1 | HTTP/2 |
|------------|------------|------------|
| Connections | keep-alive , one request at a time per connection , up to `maxConnections` per origin | one connection per origin , up to `maxStreams` requests at once |
| Bodies | `Content-Length` and chunked , trailers , `Expect : 100-continue` | `DATA` frames with flow control per stream and per connection , trailers |
| Headers | plain text with size limits | HPACK with the dynamic table and Huffman coding |
| Cleartext | yes | with prior knowledge , `http2 : 'prior'` on the client |
| TLS | yes | negotiated with ALPN `h2` |

A slow request does not hold the others on either protocol , the test `http : a slow request never blocks the others on either protocol` and the stress test check that. The benchmark `php tests/bench.php http1 http2` compares the two , see [testing.md](testing.md)

* * *

## 🛡️ Limits and safety

- Every buffer has a bound : header size , body size , WebSocket message size , HPACK table size , HTTP/2 window and number of streams
- Request smuggling vectors are refused : conflicting `Content-Length` , `Transfer-Encoding` together with `Content-Length` , bare line feeds and invalid header names
- HTTP/2 floods of `SETTINGS` , `PING` , `RST_STREAM` and empty frames close the connection with `ENHANCE_YOUR_CALM`
- Cookies follow RFC 6265 : domain and path matching , `Secure` , `HttpOnly` , `SameSite` , expiry and limits per domain

* * *

## ⚠️ What is not supported

- HTTP/3 and QUIC
- Brotli and zstd content encodings , only `gzip` and `deflate`
- The `h2c` upgrade from HTTP/1.1 with the `Upgrade` header , cleartext HTTP/2 needs prior knowledge
- HTTP/2 server push , a `PUSH_PROMISE` is refused
- WebSocket over HTTP/2 and the `permessage-deflate` extension
- HTTP/1.1 pipelining on the client
- A connection whose response body was not read to the end is closed and not reused
- `timeout` covers the exchange until the response headers , a body that streams for longer is bounded by `readTimeout` between chunks and by a `cancellation`
- `batch()` buffers every body , use tasks and streaming for large downloads

The interoperability test runs the server against `curl` and the client against a `node` server over both protocols when those tools are installed , see `tests/HttpTest.php`