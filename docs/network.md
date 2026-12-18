<h1 align = 'center'>
  Asyncio Network
</h1>

<p align = 'center'>
  Sockets , TLS , servers , proxies , connection pools and a DNS resolver written in pure PHP
</p>

* * *

## 🧩 Overview

| Piece | Purpose |
|------------|------------|
| `Socket\StreamSocket` | One non-blocking socket , TCP , UDP or unix , the same class on Revolt and on Swoole |
| `Socket\TlsContext` | Certificates , verification , ALPN , SNI and versions for both sides of a TLS connection |
| `Socket\Server` | An accept loop with a connection limit , TLS and a graceful close |
| `Socket\Connection` | Buffered reads on top of a socket : exact lengths , lines , peeking and limits |
| `Socket\Connector` | Resolves , fails over between addresses , goes through proxies and upgrades to TLS |
| `Socket\Proxy` | SOCKS5 , SOCKS4 and HTTP `CONNECT` tunnels |
| `Socket\Pool` | Bounded reuse of any kind of connection |
| `Dns\Resolver` | UDP , TCP , DNS over TLS and DNS over HTTPS with a cache , search domains and DNSSEC |

Nothing here uses an extension besides `sockets` and `openssl` , there is no cURL , no external binary and no blocking call

* * *

## 🔌 Sockets

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Socket\StreamSocket;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Socket\listen;

use function Tak\Asyncio\Socket\connect;

async(function() : void {
    $server = listen('127.0.0.1',9000);
    async(function() use($server) : void {
        while($client = $server->accept()){
            async(function() use($client) : void {
                while(is_string($data = $client->read()) and $data !== ''){
                    $client->write(strtoupper($data));
                }
                $client->close();
            });
        }
    });
    $socket = connect('127.0.0.1',9000,5);
    $socket->write('hello');
    echo $socket->read(null,5) , PHP_EOL;
    $socket->close();
    $server->close();
});

Loop::run();
```

| Function | Result |
|------------|------------|
| `listen($address,$port,$backlog)` | A listening TCP socket , `false` when the address can not be bound |
| `listenUnix($path,$backlog)` | A listening unix socket |
| `bindUdp($address,$port)` | A UDP socket , use `sendTo()` and `receiveFrom()` |
| `connect($host,$port,$timeout)` | A connected TCP socket or `false` |
| `connectTls($host,$port,$context,$timeout)` | A connected and encrypted socket or `false` |
| `connectUnix($path,$timeout)` | A connected unix socket or `false` |
| `createSocketPair()` | Two connected sockets |
| `connector($connector)` | The shared `Connector` , or replace it |

- `read($length,$timeout,$flags,$cancellation)` returns what is available up to `$length` bytes , an empty string or `false` when the peer closed , and throws `TimeoutError` or `CancelledError`
- `write($data,$timeout)` writes everything and returns the number of bytes or `false`
- A read is a partial read , it returns as soon as some bytes arrived. Use `Socket\Connection` when exact lengths or lines are needed
- `timeout` is in seconds and `-1` waits forever
- Closing a socket wakes the tasks that wait on it
- `getPeerName()` , `getSockName()` , `setOption()` , `getOption()` , `shutdown()` , `isOpen()` , `checkLiveness()` and `getStats()` complete the class

* * *

## 🔐 TLS

```php
use Tak\Asyncio\Socket\TlsContext;

use function Tak\Asyncio\Socket\connectTls;

$socket = connectTls('example.org',443,new TlsContext(alpn : ['h2','http/1.1']),10);

echo $socket->getAlpnProtocol() , PHP_EOL;

print_r($socket->getTlsInfo());

$mutual = new TlsContext(caFile : 'ca.pem',certificateFile : 'client.pem',privateKeyFile : 'client.key');

$server = new TlsContext(certificateFile : 'server.pem',privateKeyFile : 'server.key',sniCertificates : ['other.test'=>['local_cert'=>'other.pem','local_pk'=>'other.key']]);
```

| Option | Default | Meaning |
|------------|------------|------------|
| `certificateFile` , `privateKeyFile` , `passphrase` | none | The certificate of this side |
| `caFile` , `caPath` | system store | The authorities that are trusted |
| `verifyPeer` , `verifyPeerName` | `true` | Verify the chain and the host name |
| `peerName` | the host | The name to verify and to send as SNI |
| `allowSelfSigned` | `false` | Accept a self signed certificate |
| `verifyDepth` | `10` | The longest chain |
| `fingerprint` | none | Pin the SHA-256 fingerprint of the peer certificate |
| `minVersion` | `1.2` | `1.2` or `1.3` , older versions are refused |
| `securityLevel` , `ciphers` | `2` , `DEFAULT` | OpenSSL security level and cipher list |
| `alpn` | none | Protocols to offer or to accept |
| `sniCertificates` | none | Certificates per host name on a server |
| `capturePeer` | `false` | Keep the peer certificate for `getTlsInfo()` |

- `setupTls($context,$server,$timeout)` upgrades a connected socket in the middle of a stream , which is what `STARTTLS` protocols need
- A failed handshake throws a `RuntimeException` that says why , it never returns an unencrypted socket
- A server asks for a client certificate when its context has `verifyPeer` and a `caFile`
- On Swoole the native socket can not start TLS as a server in the middle of a stream , `Server::listen(portable : true)` and `new StreamSocket(portable : true)` use the stream based socket that can

* * *

## 🏛️ Server

```php
use Tak\Asyncio\Socket\Server;

use Tak\Asyncio\Socket\StreamSocket;

$server = Server::listen('0.0.0.0',9000,maxConnections : 1000);

$server->start(function(StreamSocket $client,Server $server) : void {
    $client->write('you are client number '.$server->getStats()['accepted'].PHP_EOL);
});

Loop::onSignal(SIGTERM,fn() : null => $server->close(grace : 10));
```

- `Server::listen($address,$port,$tls,$backlog,$maxConnections,$reusePort,$handshakeTimeout,$portable)` and `Server::unix($path,...)`
- `start($handler)` accepts in the background , `serve($handler)` accepts in the current task
- Every connection runs in its own task , the socket is closed when the handler returns or throws
- With `maxConnections` the server stops accepting while that many handlers run , the next clients wait in the backlog
- `close($grace)` stops accepting , waits up to `$grace` seconds for the running handlers and cancels the rest
- `getPort()` , `getAddress()` , `getConnectionCount()` and `getStats()` ( `accepted` , `active` , `peak` , `failed` )

* * *

## 📦 Buffered connection

```php
use Tak\Asyncio\Socket\Connection;

$connection = new Connection($socket,timeout : 30,limit : 1 << 20);

$connection->write("GET / HTTP/1.1\r\nHost: example.org\r\n\r\n");

$status = $connection->line();

$header = $connection->read(4);

$some = $connection->chunk(65536);
```

- `read($length)` returns exactly that many bytes or throws `ClosedError`
- `line($limit,delimiter : "\r\n")` returns one line without the delimiter , `null` at a clean end , and throws when the line is longer than `$limit`
- `chunk($length)` returns what is buffered or the next read , `null` at the end
- `peek($length)` and `unread($data)` look ahead
- `write()` keeps concurrent writers apart , two tasks never interleave their data
- `limit` bounds the buffer , `timeout` is the default for every call
- `fail($error)` closes the connection and makes every waiting and later call throw that error
- `linger($timeout)` closes after an answer the peer may not have read yet : it ends the writing side , keeps taking what the peer still sends until the peer closes or `$timeout` seconds pass ( `2` ) and closes then. A plain `close()` while the peer is still sending resets the connection , and on Windows a reset throws away the answer the peer has not read

* * *

## 🧭 Connector and proxies

```php
use Tak\Asyncio\Socket\Proxy;

use Tak\Asyncio\Socket\Connector;

use Tak\Asyncio\Socket\TlsContext;

$connector = new Connector(timeout : 10,proxy : 'socks5://user:secret@127.0.0.1:1080');

$socket = $connector->connect('example.org',443,new TlsContext);

$chain = new Connector(proxy : ['http://10.0.0.1:8080','socks5h://10.0.0.2:1080']);

$secure = new Connector(proxy : new Proxy('https','proxy.example.com',443,'user','secret',new TlsContext(caFile : '/etc/ssl/proxy-ca.pem')));
```

- A host name is resolved with the `Dns\Resolver` , up to `maxAddresses` addresses are tried in order until one connects
- The deadline covers resolving , connecting , the proxies and the TLS handshake together
- `noDelay` and `keepAlive` are on by default , `bindTo` picks the local address , `family` forces `AF_INET` or `AF_INET6`
- A failure throws `Socket\ConnectError` with the reason of the last attempt , a deadline throws `TimeoutError` that names the address it was connecting to
- On Windows a closed port is reported only after about 2 seconds , with a shorter timeout the same port gives a `TimeoutError`
- An HTTP proxy that answers `CONNECT` with `301` , `302` , `303` , `305` , `307` or `308` is asked once more on a new connection as `CONNECT host:port HTTP/1.0` without the `Host` header , the form that worked is remembered for that proxy
- When both forms are redirected and the `Location` is another proxy it is followed up to `maxRedirects` times ( `5` , `0` turns it off )

| Proxy scheme | Behaviour |
|------------|------------|
| `socks5://` | SOCKS5 with optional user and password , the name is resolved locally |
| `socks5h://` | SOCKS5 , the proxy resolves the name |
| `socks4://` | SOCKS4 with an optional user id , IPv4 targets only , the name is resolved locally |
| `socks4a://` | SOCKS4a , the proxy resolves the name |
| `http://` | HTTP `CONNECT` with optional basic authentication |
| `https://` | The same over TLS to the proxy |
| `socks5+tls://` , `socks5h+tls://` , `socks4+tls://` , `socks4a+tls://` | SOCKS inside TLS to the proxy , `socks5s://` and the like are the same |

A list of proxies is a chain , the connection goes through them in order. UDP through SOCKS5 and `BIND` are not implemented

`Proxy::parse()` reads what people usually paste

| Form | Example |
|------------|------------|
| URI | `socks5://user:secret@proxy.example.com:1080` |
| Encoded credentials | `http://us%40er:p%3Ass@10.0.0.1:8080` |
| Without a port | `socks5h://proxy.example.com` uses 1080 , `http://` uses 8080 , `https://` uses 443 |
| IPv6 | `socks5://[2001:db8::1]:1080` |
| Colon separated | `10.0.0.1:1080:user:secret` with the scheme given as the third argument of `parse()` |

- The host of a proxy may be a name , it is resolved like any other host
- An `https://` or `+tls` proxy is verified like any TLS peer , pass a `TlsContext` to `Proxy` or to `Proxy::parse()` for a private CA or to turn the verification off
- The credentials never show up in `strval($proxy)` or in the errors

A proxy that answers with a refusal throws `Socket\ProxyError` , it extends `ConnectError`

| Property | Meaning |
|------------|------------|
| `permanent` | `true` when trying again can not help , wrong credentials , an unsupported method or a server that speaks another protocol |
| `status` | The code of the proxy when it sent one , the HTTP status , the SOCKS5 reply or the SOCKS4 reply |
| `location` | Where an HTTP proxy redirected to when it refused the tunnel with a `3xx` status , the same address is in the message |

- A redirect is followed only to an absolute `http://` or `https://` address that is not the proxy itself , the tunnel is asked again from that host , a relative `Location` is a web page of the proxy and is reported as the error
- The user and the password go along only when the redirect stays on the same host or carries its own , SOCKS has no redirect in its protocol
- A redirect from a public proxy into a private , loopback or link local address is never followed , that is what a filter on the way to the proxy answers with when it replaces the proxy's reply by its block page , the error names the address and is `permanent`
- A plain `http://` or `socks` proxy sends the target address unencrypted , anything between you and the proxy can read it and answer instead , an `https://` or `+tls` proxy hides it
- Such a filter usually matches the `Host` header of the tunnel request , that is why a redirected request is sent again without it , when the second answer is from the proxy itself like `407` or `502` that one is the error
- `new Proxy('http','10.0.0.1',8080,bare : true)` sends the short form from the first request , `$proxy->bare` tells which form a proxy uses

```php
use Tak\Asyncio\Socket\ProxyError;

try {
	$socket = $connector->connect('example.org',443);
} catch(ProxyError $error){
	echo $error->permanent ? 'Check the proxy settings : ' : 'The proxy is having a bad moment : ',$error->getMessage(),PHP_EOL;
}
```

* * *

## 🏊 Pool

```php
use Tak\Asyncio\Socket\Pool;

use function Tak\Asyncio\Socket\connect;

$pool = new Pool(fn(string $key) : object => connect(...explode(':',$key)),maxPerKey : 8,maxTotal : 256,idleTimeout : 60,validate : fn(object $socket) : bool => $socket->checkLiveness());

$socket = $pool->acquire('10.0.0.5:6379',timeout : 5);

try {
    $socket->write("PING\r\n");
    $socket->read();
} finally {
    $pool->release('10.0.0.5:6379',$socket);
}
```

`acquire()` reuses an idle connection of that key , creates one while the limits allow it and otherwise waits in line. `release($key,$connection,reusable : false)` and `discard()` drop a connection , idle ones are closed after `idleTimeout`. The HTTP client is built on this class

* * *

## 🌐 DNS

```php
use Tak\Asyncio\Dns\Record;

use Tak\Asyncio\Dns\Resolver;

use function Tak\Asyncio\Dns\query;

use function Tak\Asyncio\Dns\resolve;

use function Tak\Asyncio\Dns\reverse;

print_r(resolve('example.org'));

foreach(query('example.org','MX') as $record){
    echo $record->data['preference'] , ' ' , $record->data['exchange'] , PHP_EOL;
}

print_r(reverse('1.1.1.1'));

$private = new Resolver(['tls://1.1.1.1','https://dns.google/dns-query'],timeout : 2,attempts : 2,dnssec : true);

$records = $private->secure('ietf.org',Record::A);
```

- Servers come from `/etc/resolv.conf` ( `$PREFIX/etc/resolv.conf` on Termux ) , on Windows from the `Tcpip` registry key read with `reg query` and kept for a minute , with `1.1.1.1` and `8.8.8.8` as the fallback , or from the constructor as `udp://` , `tcp://` , `tls://` and `https://` addresses
- `/etc/hosts` , search domains , `ndots` and `rotate` are honoured
- A truncated UDP answer is asked again over TCP , EDNS is used with a payload of 1232 bytes
- Answers are cached by their TTL up to `cacheSize` entries , negative answers for `negativeTtl` seconds , concurrent questions for the same name share one request
- Record types : `A` , `AAAA` , `NS` , `CNAME` , `PTR` , `MX` , `TXT` , `SOA` , `SRV` , `NAPTR` , `CAA` , `DS` , `DNSKEY` , `RRSIG` , `NSEC` , `NSEC3` , `TLSA` , `SSHFP` , `SVCB` , `HTTPS` , anything else is returned raw
- `resolve($host,$family)` returns addresses , `query($name,$type)` returns `Record` objects , `lookup()` returns the whole `Message` , `reverse($address)` returns names
- A failure throws `Dns\DnsError` with the `rcode`
- `getStats()` and `getCapabilities()` report what the resolver does and what it can do here

### DNSSEC

`secure($name,$type)` validates the answer from the root down : the `RRSIG` of the records , the `DNSKEY` of the zone and the `DS` chain to the built in trust anchors , with RSA , ECDSA and Ed25519 where OpenSSL and sodium provide them

- Only positive answers are validated , a signed proof that a name does not exist ( `NSEC` , `NSEC3` ) is not checked
- An unsigned zone is reported as an error by `secure()` , the plain calls still answer
- `dnssec : true` on the resolver asks the upstream server for signed data , the `authenticated` flag of the `Message` from `lookup()` then says whether that server validated it , which trusts that server and the path to it

* * *

## 🔁 Revolt and Swoole

- On Revolt a socket is a `Socket` of `ext-sockets` watched by the loop , or a stream when TLS or `portable` is used
- On Swoole a socket is a `Swoole\Coroutine\Socket` , the library does not enable `SWOOLE_HOOK_SOCKETS` any more and does not need it
- The API , the errors and the timeouts are the same on both , the tests in `tests/SocketTest.php` and `tests/DnsTest.php` run on both
- With Revolt on `stream_select` descriptors above 1024 can not be watched , install `ext-ev` , `ext-event` or `ext-uv` or use Swoole for thousands of connections

* * *

## ⚠️ Limits

- TLS 1.0 and 1.1 are refused , `minVersion` only accepts `1.2` and `1.3`
- `setupTls()` throws on a failed handshake where it used to return `false` , its `timeout` is a deadline for the whole handshake on both drivers
- No QUIC , no SCTP , no raw sockets
- No UDP through proxies
- DNSSEC denial of existence is not validated , DNS over QUIC is not implemented , zone transfers are not implemented
- Windows named pipes are not supported , unix sockets need a platform that has them
- On Windows a listening socket does not set `SO_REUSEADDR` , there it would let another program take the same port